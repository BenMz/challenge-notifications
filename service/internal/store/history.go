package store

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"slices"
	"time"
)

// EventHistory is everything known about one Event
type EventHistory struct {
	Event
	Deliveries []DeliveryHistory
}

type DeliveryHistory struct {
	Token       string
	Platform    string
	State       string
	DeliveredAt time.Time // zero unless Delivered
	ConfirmedAt time.Time // zero unless the gateway's callback arrived
	EndedAt     time.Time // zero while pending
	Attempts    []AttemptRecord
}

type AttemptRecord struct {
	StartedAt  time.Time
	FinishedAt time.Time // zero while in flight
	Outcome    string    // "" while in flight
	HTTPStatus int
	RetryAfter time.Duration
	Err        string
}

// History returns an Event's full history; found is false for an unknown event_id.
func (s *Store) History(ctx context.Context, eventID string) (h EventHistory, found bool, err error) {
	h.Event, err = getEvent(ctx, s.db, eventID)
	if errors.Is(err, sql.ErrNoRows) {
		return h, false, nil
	}
	if err != nil {
		return h, false, err
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT d.id, d.token, d.platform, d.state, d.delivered_at, d.confirmed_at, d.ended_at,
		       a.started_at, a.finished_at, a.outcome, a.http_status, a.retry_after_ms, a.error
		FROM deliveries d LEFT JOIN attempts a ON a.delivery_id = d.id
		WHERE d.event_id = ?
		ORDER BY d.token, a.id`, eventID)
	if err != nil {
		return h, false, err
	}
	defer rows.Close()
	var lastID int64
	for rows.Next() {
		var (
			id                                  int64
			d                                   DeliveryHistory
			delivered, confirmed, ended         sql.NullInt64
			started, finished, status, retryAft sql.NullInt64
			outcome, errText                    sql.NullString
		)
		if err := rows.Scan(&id, &d.Token, &d.Platform, &d.State, &delivered, &confirmed, &ended,
			&started, &finished, &outcome, &status, &retryAft, &errText); err != nil {
			return h, false, err
		}
		if id != lastID {
			d.DeliveredAt, d.ConfirmedAt, d.EndedAt = optTime(delivered), optTime(confirmed), optTime(ended)
			h.Deliveries = append(h.Deliveries, d)
			lastID = id
		}
		if started.Valid {
			cur := &h.Deliveries[len(h.Deliveries)-1]
			cur.Attempts = append(cur.Attempts, AttemptRecord{
				StartedAt: fromMS(started.Int64), FinishedAt: optTime(finished),
				Outcome: outcome.String, HTTPStatus: int(status.Int64),
				RetryAfter: time.Duration(retryAft.Int64) * time.Millisecond, Err: errText.String,
			})
		}
	}
	return h, true, rows.Err()
}

// Metrics is a service-wide snapshot.
type Metrics struct {
	EventsAccepted int
	// Accepted Events that fanned out to no Device (the Recipient had no
	// active Devices): nobody will be told about them.
	EventsWithoutDeliveries int
	Deliveries              map[string]int // by state
	Attempts                map[string]int // by outcome; "in_flight" for unfinished
	Late                    int            // Deliveries not Delivered within lateAfter of acceptance
	// Acceptance-to-Delivered latency over all Delivered Deliveries.
	P50, P95, P99 time.Duration
	// The same, per Priority ("high", "normal"); a Priority with no
	// Delivered Deliveries is absent.
	ByPriority map[string]Latency
}

// Latency is a set of nearest-rank percentiles.
type Latency struct{ P50, P95, P99 time.Duration }

func latencyOf(sorted []time.Duration) Latency {
	return Latency{percentile(sorted, 0.50), percentile(sorted, 0.95), percentile(sorted, 0.99)}
}

// Metrics computes a snapshot. A Delivery is Late if it was Delivered more
// than lateAfter after its Event was accepted, or is still pending past that.
func (s *Store) Metrics(ctx context.Context, now time.Time, lateAfter time.Duration) (Metrics, error) {
	m := Metrics{Deliveries: map[string]int{}, Attempts: map[string]int{}, ByPriority: map[string]Latency{}}
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events`).Scan(&m.EventsAccepted); err != nil {
		return m, err
	}
	if err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM events e
		WHERE NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.event_id = e.event_id)`).
		Scan(&m.EventsWithoutDeliveries); err != nil {
		return m, err
	}
	if err := countInto(ctx, s.db, m.Deliveries, `SELECT state, COUNT(*) FROM deliveries GROUP BY state`); err != nil {
		return m, err
	}
	if err := countInto(ctx, s.db, m.Attempts,
		`SELECT COALESCE(outcome, 'in_flight'), COUNT(*) FROM attempts GROUP BY 1`); err != nil {
		return m, err
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT d.state, d.delivered_at, e.accepted_at, e.priority
		FROM deliveries d JOIN events e ON e.event_id = d.event_id
		WHERE d.state IN (?, ?)`, StateDelivered, StatePending)
	if err != nil {
		return m, err
	}
	defer rows.Close()
	var latencies []time.Duration
	byPriority := map[string][]time.Duration{}
	for rows.Next() {
		var state, priority string
		var delivered sql.NullInt64
		var accepted int64
		if err := rows.Scan(&state, &delivered, &accepted, &priority); err != nil {
			return m, err
		}
		if state == StatePending {
			if now.Sub(fromMS(accepted)) > lateAfter {
				m.Late++
			}
			continue
		}
		lat := time.Duration(delivered.Int64-accepted) * time.Millisecond
		latencies = append(latencies, lat)
		byPriority[priority] = append(byPriority[priority], lat)
		if lat > lateAfter {
			m.Late++
		}
	}
	if err := rows.Err(); err != nil {
		return m, err
	}
	slices.Sort(latencies)
	all := latencyOf(latencies)
	m.P50, m.P95, m.P99 = all.P50, all.P95, all.P99
	for p, lat := range byPriority {
		slices.Sort(lat)
		m.ByPriority[p] = latencyOf(lat)
	}
	return m, nil
}

// percentile uses the nearest-rank method on sorted values.
func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(math.Ceil(float64(len(sorted)) * p)) // 1-based
	return sorted[min(max(rank, 1), len(sorted))-1]
}

func countInto(ctx context.Context, db *sql.DB, into map[string]int, query string) error {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var k string
		var n int
		if err := rows.Scan(&k, &n); err != nil {
			return err
		}
		into[k] = n
	}
	return rows.Err()
}

func optTime(v sql.NullInt64) time.Time {
	if !v.Valid {
		return time.Time{}
	}
	return fromMS(v.Int64)
}
