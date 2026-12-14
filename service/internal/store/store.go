// Package store is the service's only state: Events, Devices, Deliveries and
// their Attempt history, in one SQLite file (see docs/adr/0004).
//
// Every method is one short transaction. The database is opened with a single
// connection, so writes are serialized and no transaction ever sees SQLITE_BUSY.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

// Delivery states. A Delivery starts pending and ends in exactly one of the others.
const (
	StatePending   = "pending"
	StateDelivered = "delivered"
	StateExpired   = "expired"   // its Device was rejected permanently by the provider
	StateCancelled = "cancelled" // its Device was removed or moved to another Recipient
	StateFailed    = "failed"    // the provider rejected this push permanently (e.g. 400, 413)
)

// Device statuses.
const (
	DeviceActive  = "active"
	DeviceExpired = "expired"
)

type Store struct {
	db *sql.DB
}

// Open opens (creating if needed) the database at path.
//
// WAL with synchronous=NORMAL survives a process crash (kill -9) but not a
// power cut; that matches the requirement (docs/adr/0004).
func Open(path string) (*Store, error) {
	if dir := filepath.Dir(path); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create db dir: %w", err)
		}
	}
	dsn := "file:" + path +
		"?_pragma=journal_mode(WAL)" +
		"&_pragma=synchronous(NORMAL)" +
		"&_pragma=busy_timeout(5000)" +
		"&_pragma=foreign_keys(ON)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error { return s.db.Close() }

const schema = `
CREATE TABLE IF NOT EXISTS events (
	seq          INTEGER PRIMARY KEY AUTOINCREMENT, -- acceptance order = Recipient order
	event_id     TEXT NOT NULL UNIQUE,
	recipient    TEXT NOT NULL,
	title        TEXT NOT NULL,
	body         TEXT NOT NULL,
	priority     TEXT NOT NULL,
	occurred_at  TEXT NOT NULL,
	accepted_at  INTEGER NOT NULL -- unix ms
);

CREATE TABLE IF NOT EXISTS devices (
	token         TEXT PRIMARY KEY,
	user_id       TEXT NOT NULL,
	platform      TEXT NOT NULL,
	status        TEXT NOT NULL,
	registered_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS devices_by_user ON devices(user_id);

CREATE TABLE IF NOT EXISTS deliveries (
	id           INTEGER PRIMARY KEY AUTOINCREMENT, -- increases with events.seq
	event_id     TEXT NOT NULL REFERENCES events(event_id),
	token        TEXT NOT NULL,
	platform     TEXT NOT NULL,
	state        TEXT NOT NULL,
	delivered_at INTEGER, -- unix ms
	confirmed_at INTEGER, -- unix ms, when the gateway's delivery callback arrived
	ended_at     INTEGER, -- unix ms, any end state
	UNIQUE (event_id, token)
);
CREATE INDEX IF NOT EXISTS deliveries_pending_by_token ON deliveries(token, state, id);

CREATE TABLE IF NOT EXISTS attempts (
	id           INTEGER PRIMARY KEY AUTOINCREMENT,
	delivery_id  INTEGER NOT NULL REFERENCES deliveries(id),
	started_at   INTEGER NOT NULL,
	finished_at  INTEGER,
	outcome      TEXT, -- NULL while in flight
	http_status  INTEGER,
	retry_after_ms INTEGER,
	error        TEXT
);
CREATE INDEX IF NOT EXISTS attempts_by_delivery ON attempts(delivery_id);
`

// Event is an accepted request to tell a Recipient something.
type Event struct {
	ID         string
	Recipient  string
	Title      string
	Body       string
	Priority   string
	OccurredAt string
	AcceptedAt time.Time
}

// Device is one push endpoint of a Recipient.
type Device struct {
	Token    string
	UserID   string
	Platform string
}

// Delivery is everything a worker needs to attempt one Event on one Device.
type Delivery struct {
	ID         int64
	EventID    string
	Token      string
	Platform   string
	Priority   string
	Title      string
	Body       string
	AcceptedAt time.Time
	// Registration identifies the Device registration this Delivery was
	// loaded under (its registered_at). A 410 only expires the Device if the
	// registration is still the same, so a late 410 cannot undo a fresh
	// re-registration.
	Registration int64
	// InterruptedAt is when its latest Attempt started, if that Attempt was
	// cut off by a crash; zero otherwise. The push may still land, so it is
	// not re-sent until that Attempt would have timed out (docs/adr/0001).
	InterruptedAt time.Time
}

// AcceptResult says what AcceptEvent did.
type AcceptResult struct {
	Duplicate bool     // event_id was already accepted; nothing changed
	Existing  Event    // the stored Event, when Duplicate
	Tokens    []string // Devices that got a new pending Delivery
}

// AcceptEvent stores ev and fans it out into one pending Delivery per active
// Device of its Recipient, atomically. If the Recipient has no Devices at all,
// defaults are registered first (auto-provisioning; may be empty).
// A repeated event_id changes nothing and reports Duplicate.
func (s *Store) AcceptEvent(ctx context.Context, ev Event, defaults []Device) (AcceptResult, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return AcceptResult{}, err
	}
	defer tx.Rollback()

	res, err := tx.ExecContext(ctx, `
		INSERT INTO events (event_id, recipient, title, body, priority, occurred_at, accepted_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (event_id) DO NOTHING`,
		ev.ID, ev.Recipient, ev.Title, ev.Body, ev.Priority, ev.OccurredAt, ms(ev.AcceptedAt))
	if err != nil {
		return AcceptResult{}, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		existing, err := getEvent(ctx, tx, ev.ID)
		if err != nil {
			return AcceptResult{}, err
		}
		return AcceptResult{Duplicate: true, Existing: existing}, nil
	}

	if len(defaults) > 0 {
		var count int
		if err := tx.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM devices WHERE user_id = ?`, ev.Recipient).Scan(&count); err != nil {
			return AcceptResult{}, err
		}
		if count == 0 {
			for _, d := range defaults {
				if _, err := tx.ExecContext(ctx, `
					INSERT INTO devices (token, user_id, platform, status, registered_at)
					VALUES (?, ?, ?, ?, ?) ON CONFLICT (token) DO NOTHING`,
					d.Token, ev.Recipient, d.Platform, DeviceActive, ms(ev.AcceptedAt)); err != nil {
					return AcceptResult{}, err
				}
			}
		}
	}

	rows, err := tx.QueryContext(ctx, `
		SELECT token, platform FROM devices
		WHERE user_id = ? AND status = ? ORDER BY token`, ev.Recipient, DeviceActive)
	if err != nil {
		return AcceptResult{}, err
	}
	var devices []Device
	for rows.Next() {
		var d Device
		if err := rows.Scan(&d.Token, &d.Platform); err != nil {
			rows.Close()
			return AcceptResult{}, err
		}
		devices = append(devices, d)
	}
	// A read that fails partway ends the loop early; without this check the
	// Event would commit with Deliveries missing, and a retried /notify is a
	// Duplicate, so they would never be created.
	if err := rows.Err(); err != nil {
		rows.Close()
		return AcceptResult{}, err
	}
	rows.Close()

	out := AcceptResult{}
	for _, d := range devices {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO deliveries (event_id, token, platform, state) VALUES (?, ?, ?, ?)`,
			ev.ID, d.Token, d.Platform, StatePending); err != nil {
			return AcceptResult{}, err
		}
		out.Tokens = append(out.Tokens, d.Token)
	}
	return out, tx.Commit()
}

func getEvent(ctx context.Context, q querier, eventID string) (Event, error) {
	var e Event
	var accepted int64
	err := q.QueryRowContext(ctx, `
		SELECT event_id, recipient, title, body, priority, occurred_at, accepted_at
		FROM events WHERE event_id = ?`, eventID).
		Scan(&e.ID, &e.Recipient, &e.Title, &e.Body, &e.Priority, &e.OccurredAt, &accepted)
	e.AcceptedAt = fromMS(accepted)
	return e, err
}

// RegisterDevice makes token an active Device of d.UserID.
//   - Registering the same token for the same user again is a no-op.
//   - A token registered to another user moves to d.UserID; its pending
//     Deliveries for the old Recipient are Cancelled.
//   - An expired token becomes active again.
func (s *Store) RegisterDevice(ctx context.Context, d Device, now time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var owner, status string
	err = tx.QueryRowContext(ctx, `SELECT user_id, status FROM devices WHERE token = ?`, d.Token).Scan(&owner, &status)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO devices (token, user_id, platform, status, registered_at)
			VALUES (?, ?, ?, ?, ?)`,
			d.Token, d.UserID, d.Platform, DeviceActive, ms(now)); err != nil {
			return err
		}
		return tx.Commit()
	case err != nil:
		return err
	}

	if owner != d.UserID {
		if err := endPending(ctx, tx, d.Token, StateCancelled, now); err != nil {
			return err
		}
	}
	if owner == d.UserID && status == DeviceActive {
		// Same user, already active: a no-op (platform may be refreshed).
		_, err := tx.ExecContext(ctx, `UPDATE devices SET platform = ? WHERE token = ?`, d.Platform, d.Token)
		if err != nil {
			return err
		}
		return tx.Commit()
	}
	// Moved or revived: a new registration. registered_at must change even
	// within the same millisecond, so a 410 for the old one is recognisable.
	if _, err := tx.ExecContext(ctx, `
		UPDATE devices SET user_id = ?, platform = ?, status = ?,
		       registered_at = MAX(?, registered_at + 1)
		WHERE token = ?`,
		d.UserID, d.Platform, DeviceActive, ms(now), d.Token); err != nil {
		return err
	}
	return tx.Commit()
}

// RemoveDevice deletes a Device and Cancels its pending Deliveries.
// found is false if no such Device exists.
func (s *Store) RemoveDevice(ctx context.Context, token string, now time.Time) (found bool, err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `DELETE FROM devices WHERE token = ?`, token)
	if err != nil {
		return false, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return false, nil
	}
	if err := endPending(ctx, tx, token, StateCancelled, now); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

// endPending moves every pending Delivery of a Device to an end state.
func endPending(ctx context.Context, tx *sql.Tx, token, state string, now time.Time) error {
	_, err := tx.ExecContext(ctx, `
		UPDATE deliveries SET state = ?, ended_at = ? WHERE token = ? AND state = ?`,
		state, ms(now), token, StatePending)
	return err
}

// NextPending returns the next pending Delivery for a Device: the oldest high
// Priority one, else the oldest normal one. Order holds within each Priority
// (docs/adr/0005).
func (s *Store) NextPending(ctx context.Context, token string) (Delivery, bool, error) {
	var d Delivery
	var accepted int64
	var interrupted sql.NullInt64
	err := s.db.QueryRowContext(ctx, `
		SELECT d.id, d.event_id, d.token, d.platform, e.priority, e.title, e.body, e.accepted_at,
		       (SELECT CASE WHEN a.outcome = ? THEN a.started_at END
		        FROM attempts a WHERE a.delivery_id = d.id ORDER BY a.id DESC LIMIT 1),
		       COALESCE(dev.registered_at, 0)
		FROM deliveries d
		JOIN events e ON e.event_id = d.event_id
		LEFT JOIN devices dev ON dev.token = d.token
		WHERE d.token = ? AND d.state = ?
		ORDER BY e.priority = 'high' DESC, d.id LIMIT 1`, OutcomeInterrupted, token, StatePending).
		Scan(&d.ID, &d.EventID, &d.Token, &d.Platform, &d.Priority, &d.Title, &d.Body, &accepted, &interrupted,
			&d.Registration)
	if errors.Is(err, sql.ErrNoRows) {
		return Delivery{}, false, nil
	}
	if err != nil {
		return Delivery{}, false, err
	}
	d.AcceptedAt = fromMS(accepted)
	d.InterruptedAt = optTime(interrupted)
	return d, true, nil
}

// ConfirmDelivery records the gateway's delivery callback. A pending Delivery
// becomes Delivered, which stops further Attempts even if the Attempt's own
// response was lost. found is false if no such Delivery exists.
func (s *Store) ConfirmDelivery(ctx context.Context, eventID, token string, now time.Time) (found bool, err error) {
	res, err := s.db.ExecContext(ctx, `
		UPDATE deliveries SET
			state        = CASE WHEN state = ? THEN ? ELSE state END,
			delivered_at = CASE WHEN state = ? THEN ? ELSE delivered_at END,
			ended_at     = CASE WHEN state = ? THEN ? ELSE ended_at END,
			confirmed_at = ?
		WHERE event_id = ? AND token = ?`,
		StatePending, StateDelivered,
		StatePending, ms(now),
		StatePending, ms(now),
		ms(now), eventID, token)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// Recover runs once at startup. Attempts left in flight by a previous process
// are marked interrupted: there is no way to know whether the gateway accepted them, so
// their Deliveries stay pending and will be re-sent (docs/adr/0001). It
// returns every Device with pending Deliveries, so workers can be restarted.
func (s *Store) Recover(ctx context.Context, now time.Time) (tokens []string, interrupted int, err error) {
	res, err := s.db.ExecContext(ctx, `
		UPDATE attempts SET outcome = ?, finished_at = ? WHERE outcome IS NULL`,
		OutcomeInterrupted, ms(now))
	if err != nil {
		return nil, 0, err
	}
	n, _ := res.RowsAffected()

	rows, err := s.db.QueryContext(ctx, `
		SELECT token FROM deliveries WHERE state = ? GROUP BY token ORDER BY MIN(id)`, StatePending)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err != nil {
			return nil, 0, err
		}
		tokens = append(tokens, t)
	}
	return tokens, int(n), rows.Err()
}

// Attempt outcomes, as recorded in the history.
const (
	OutcomeDelivered   = "delivered"
	OutcomeExpired     = "expired"
	OutcomeRateLimited = "rate_limited"
	OutcomeTransient   = "transient"
	OutcomeTimeout     = "timeout"
	OutcomeRejected    = "rejected"    // permanent 4xx; the Delivery ends Failed
	OutcomeInterrupted = "interrupted" // the process died while it was in flight
)

// AttemptResult is what happened to one Attempt.
type AttemptResult struct {
	Outcome    string
	HTTPStatus int
	RetryAfter time.Duration
	Err        string
}

// BeginAttempt records that an Attempt is about to be made, before the gateway
// call, so a crash leaves a visible in-flight Attempt behind.
func (s *Store) BeginAttempt(ctx context.Context, deliveryID int64, now time.Time) (int64, error) {
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO attempts (delivery_id, started_at) VALUES (?, ?)`, deliveryID, ms(now))
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

// FinishAttempt records an Attempt's result and applies its effect to the
// Delivery (and Device) in the same transaction. Call it as soon as the
// gateway responds: the gap between the two is the duplicate window of
// docs/adr/0001.
func (s *Store) FinishAttempt(ctx context.Context, attemptID int64, d Delivery, r AttemptResult, now time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `
		UPDATE attempts SET finished_at = ?, outcome = ?, http_status = ?, retry_after_ms = ?, error = ?
		WHERE id = ?`,
		ms(now), r.Outcome, nullIfZero(r.HTTPStatus), nullIfZero(int(r.RetryAfter/time.Millisecond)),
		nullIfZero(r.Err), attemptID); err != nil {
		return err
	}

	switch r.Outcome {
	case OutcomeRejected:
		if _, err := tx.ExecContext(ctx, `
			UPDATE deliveries SET state = ?, ended_at = ? WHERE id = ? AND state = ?`,
			StateFailed, ms(now), d.ID, StatePending); err != nil {
			return err
		}
	case OutcomeDelivered:
		if _, err := tx.ExecContext(ctx, `
			UPDATE deliveries SET state = ?, delivered_at = ?, ended_at = ?
			WHERE id = ? AND state = ?`,
			StateDelivered, ms(now), ms(now), d.ID, StatePending); err != nil {
			return err
		}
	case OutcomeExpired:
		// Only if the Device is still the registration this push was sent
		// under. If it was re-registered meanwhile, the 410 is about the old
		// registration: the Device and its new Deliveries are left alone.
		res, err := tx.ExecContext(ctx,
			`UPDATE devices SET status = ? WHERE token = ? AND registered_at = ?`,
			DeviceExpired, d.Token, d.Registration)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			if err := endPending(ctx, tx, d.Token, StateExpired, now); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

type querier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func ms(t time.Time) int64     { return t.UnixMilli() }
func fromMS(v int64) time.Time { return time.UnixMilli(v) }

// nullIfZero stores v's zero value as NULL.
func nullIfZero[T comparable](v T) any {
	var zero T
	if v == zero {
		return nil
	}
	return v
}
