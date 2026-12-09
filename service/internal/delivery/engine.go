// Package delivery moves pending Deliveries to the push gateway.
//
// Each Device with pending Deliveries has exactly one worker goroutine, which
// takes them in Recipient order and makes one Attempt at a time
// (docs/adr/0003). Ordering and "one Attempt in flight per Delivery" hold by
// construction.
package delivery

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/benmz/challenge-notifications/service/internal/gateway"
	"github.com/benmz/challenge-notifications/service/internal/store"
)

// Config is the single definition of the engine's settings. app.Config
// holds it whole and passes it through, rather than copying fields one by
// one: a copied field that is forgotten silently stays zero, which happened
// to AttemptTimeout and LateAfter.
type Config struct {
	CallbackURL        string // passed on every push so the gateway can confirm delivery
	GatewayConcurrency int    // max gateway calls in flight across all Devices

	// Retry timing. Transient failures back off exponentially with full jitter
	// from BackoffBase, capped per Priority; a 429 waits exactly its
	// Retry-After plus up to RetryAfterJitter. Retries never give up.
	BackoffBase      time.Duration
	BackoffCapHigh   time.Duration
	BackoffCapNormal time.Duration
	RetryAfterJitter time.Duration
	// RetryAfterCap bounds how long one 429 can stall a Device. The
	// provider's wait is honoured up to this; longer requests are cut to it
	// (and logged), because an hour-long stall would hold back every later
	// Event to that phone.
	RetryAfterCap time.Duration

	LateAfter time.Duration // only used to flag late deliveries in logs

	// AttemptTimeout is how long a push can take before the gateway has
	// decided. After a crash, an interrupted Delivery waits this long from
	// its Attempt's start before being re-sent, so a push that landed while
	// the service was down can be confirmed by its callback instead (docs/adr/0001).
	AttemptTimeout time.Duration
}

type Engine struct {
	cfg   Config
	store *store.Store
	gw    *gateway.Client
	log   *slog.Logger
	slots *slots

	// Two levels of stopping. drain stops workers between Attempts (graceful);
	// ctx also aborts Attempts in flight (abrupt). drain is derived from ctx.
	ctx         context.Context
	cancel      context.CancelFunc
	drain       context.Context
	cancelDrain context.CancelFunc

	mu      sync.Mutex
	workers map[string]chan struct{} // token -> wake signal of its running worker
	wg      sync.WaitGroup
}

func New(cfg Config, st *store.Store, gw *gateway.Client, log *slog.Logger) *Engine {
	ctx, cancel := context.WithCancel(context.Background())
	drain, cancelDrain := context.WithCancel(ctx)
	return &Engine{cfg: cfg, store: st, gw: gw, log: log, slots: newSlots(cfg.GatewayConcurrency),
		ctx: ctx, cancel: cancel, drain: drain, cancelDrain: cancelDrain,
		workers: map[string]chan struct{}{}}
}

// Wake tells the Device's worker there may be new pending work, starting the
// worker if the Device has none.
func (e *Engine) Wake(token string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.drain.Err() != nil {
		return
	}
	if wake, ok := e.workers[token]; ok {
		select {
		case wake <- struct{}{}:
		default: // already signalled
		}
		return
	}
	wake := make(chan struct{}, 1)
	e.workers[token] = wake
	e.wg.Add(1)
	go e.work(token, wake)
}

// work drains one Device's pending Deliveries, oldest first, then exits.
func (e *Engine) work(token string, wake chan struct{}) {
	defer e.wg.Done()
	var lastID int64 // Delivery being retried, and how many times it has failed
	var failures int
	for {
		if e.drain.Err() != nil {
			return
		}
		d, ok, err := e.store.NextPending(e.ctx, token)
		if err != nil {
			e.log.Error("load next delivery", "device", token, "err", err)
			e.sleep(e.backoff("normal", failures))
			failures++
			continue
		}
		if !ok {
			if e.retire(token, wake) {
				return
			}
			continue
		}
		if hold := time.Until(d.InterruptedAt.Add(e.cfg.AttemptTimeout)); !d.InterruptedAt.IsZero() && hold > 0 {
			e.log.Info("holding interrupted delivery for a possible late confirmation",
				"event_id", d.EventID, "device", d.Token, "hold_ms", hold.Milliseconds())
			e.sleep(hold)
			continue // reload: the callback may have marked it Delivered
		}
		if d.ID != lastID {
			lastID, failures = d.ID, 0
		}
		out, ok := e.deliver(d)
		if !ok {
			return
		}
		log := e.log.With("event_id", d.EventID, "device", d.Token, "priority", d.Priority,
			"attempt", failures+1, "outcome", out.Kind.String(), "http_status", out.Status)
		switch out.Kind {
		case gateway.Accepted:
			latency := time.Since(d.AcceptedAt)
			log.Info("delivered", "latency_ms", latency.Milliseconds(), "late", latency > e.cfg.LateAfter)
			continue
		case gateway.Expired:
			log.Warn("device expired; its pending deliveries are ended")
			continue
		case gateway.Rejected:
			log.Error("push rejected permanently; delivery failed", "err", errString(out.Err))
			continue
		case gateway.RateLimited:
			asked := out.RetryAfter
			if e.cfg.RetryAfterCap > 0 && asked > e.cfg.RetryAfterCap {
				log.Warn("Retry-After longer than the cap; waiting the cap instead",
					"retry_after_ms", asked.Milliseconds(), "cap_ms", e.cfg.RetryAfterCap.Milliseconds())
				asked = e.cfg.RetryAfterCap
			}
			wait := asked + jitter(e.cfg.RetryAfterJitter)
			log.Info("rate limited; retrying", "wait_ms", wait.Milliseconds())
			e.sleep(wait)
		default:
			wait := e.backoff(d.Priority, failures)
			level := slog.LevelInfo
			if out.Status == http.StatusUnauthorized || out.Status == http.StatusForbidden {
				level = slog.LevelError // needs an operator: fix the gateway credentials
			}
			log.Log(e.ctx, level, "attempt failed; retrying", "wait_ms", wait.Milliseconds(), "err", errString(out.Err))
			e.sleep(wait)
		}
		failures++
	}
}

// backoff is full jitter: a random wait up to base*2^failures, capped by Priority.
func (e *Engine) backoff(priority string, failures int) time.Duration {
	limit := e.cfg.BackoffCapNormal
	if priority == "high" {
		limit = e.cfg.BackoffCapHigh
	}
	ceiling := e.cfg.BackoffBase << min(failures, 30)
	if ceiling <= 0 || ceiling > limit {
		ceiling = limit
	}
	return jitter(ceiling)
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func jitter(upTo time.Duration) time.Duration {
	if upTo <= 0 {
		return 0
	}
	return rand.N(upTo)
}

// sleep waits d, returning early if the engine is stopping.
func (e *Engine) sleep(d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-e.drain.Done():
	}
}

// retire removes the worker unless it was woken since it last looked, in
// which case it must look again. Holding mu makes this race-free with Wake.
func (e *Engine) retire(token string, wake chan struct{}) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	select {
	case <-wake:
		return false
	default:
		delete(e.workers, token)
		return true
	}
}

// deliver makes one Attempt for d and records it. ok is false only when the
// engine is stopping. A store failure is reported as Transient so the worker
// backs off and tries again; it must never exit while still registered.
func (e *Engine) deliver(d store.Delivery) (out gateway.Outcome, ok bool) {
	if err := e.slots.acquire(e.drain, d.Priority == "high"); err != nil {
		return out, false // stopping
	}
	defer e.slots.release()

	attemptID, err := e.store.BeginAttempt(e.ctx, d.ID, time.Now())
	if err != nil {
		e.log.Error("begin attempt", "event_id", d.EventID, "device", d.Token, "err", err)
		return gateway.Outcome{Kind: gateway.Transient, Err: err}, e.ctx.Err() == nil
	}
	out = e.gw.Send(e.ctx, gateway.Push{
		EventID: d.EventID, DeviceToken: d.Token, Platform: d.Platform,
		Priority: d.Priority, Title: d.Title, Body: d.Body, CallbackURL: e.cfg.CallbackURL,
	})
	if e.ctx.Err() != nil {
		return out, false // stopping abruptly: leave the Attempt in flight, it is re-sent on restart
	}
	res := store.AttemptResult{HTTPStatus: out.Status, RetryAfter: out.RetryAfter}
	if out.Err != nil {
		res.Err = out.Err.Error()
	}
	switch out.Kind {
	case gateway.Accepted:
		res.Outcome = store.OutcomeDelivered
	case gateway.Expired:
		res.Outcome = store.OutcomeExpired
	case gateway.RateLimited:
		res.Outcome = store.OutcomeRateLimited
	case gateway.Timeout:
		res.Outcome = store.OutcomeTimeout
	case gateway.Rejected:
		res.Outcome = store.OutcomeRejected
	default:
		res.Outcome = store.OutcomeTransient
	}
	if err := e.store.FinishAttempt(context.Background(), attemptID, d, res, time.Now()); err != nil {
		// The Delivery stays pending and will be re-sent: a possible duplicate,
		// preferred over a possible drop (docs/adr/0001).
		e.log.Error("finish attempt", "event_id", d.EventID, "device", d.Token, "err", err)
		return gateway.Outcome{Kind: gateway.Transient, Err: err}, true
	}
	return out, true
}

// Drain stops workers from starting new Attempts and waits for those in
// flight to finish and be recorded. If ctx ends first, the rest are abandoned
// (and re-sent on restart) and ctx's error is returned.
func (e *Engine) Drain(ctx context.Context) error {
	e.mu.Lock()
	e.cancelDrain()
	e.mu.Unlock()

	done := make(chan struct{})
	go func() { e.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		e.Stop()
		return ctx.Err()
	}
}

// Stop halts all workers immediately, abandoning in-flight Attempts.
func (e *Engine) Stop() {
	e.mu.Lock()
	e.cancel()
	e.mu.Unlock()
	e.wg.Wait()
}
