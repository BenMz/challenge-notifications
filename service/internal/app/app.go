// Package app wires the notifier together and owns its lifecycle.
package app

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/benmz/challenge-notifications/service/internal/api"
	"github.com/benmz/challenge-notifications/service/internal/delivery"
	"github.com/benmz/challenge-notifications/service/internal/gateway"
	"github.com/benmz/challenge-notifications/service/internal/store"
)

// AutoProvision says what to do for a Recipient with no Devices.
type AutoProvision string

const (
	AutoProvisionOff    AutoProvision = "off"
	AutoProvisionOne    AutoProvision = "one"
	AutoProvisionRandom AutoProvision = "random"
)

type Config struct {
	GatewayURL         string
	PublicURL          string // this service's address, for delivery callbacks
	DBPath             string
	GatewayConcurrency int
	AutoProvision      AutoProvision

	AttemptTimeout   time.Duration // per push; keep above the gateway's worst-case latency
	BackoffBase      time.Duration
	BackoffCapHigh   time.Duration
	BackoffCapNormal time.Duration
	RetryAfterJitter time.Duration
	LateAfter        time.Duration // a Delivery not Delivered by then is Late (reported, never abandoned)

	Logger *slog.Logger // nil discards logs
}

// DefaultConfig holds the production defaults agreed in the design.
func DefaultConfig() Config {
	return Config{
		GatewayURL:         "http://localhost:9000",
		PublicURL:          "http://localhost:8080",
		DBPath:             "./data/notifier.db",
		GatewayConcurrency: 256,
		AutoProvision:      AutoProvisionOne,
		AttemptTimeout:     4500 * time.Millisecond, // just above the mock gateway's 4s worst case; see SUBMISSION.md
		BackoffBase:        100 * time.Millisecond,
		BackoffCapHigh:     2 * time.Second,
		BackoffCapNormal:   10 * time.Second,
		RetryAfterJitter:   100 * time.Millisecond,
		LateAfter:          5 * time.Second,
	}
}

type App struct {
	store  *store.Store
	engine *delivery.Engine
	api    *api.API
}

func New(cfg Config) (*App, error) {
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	st, err := store.Open(cfg.DBPath)
	if err != nil {
		return nil, err
	}
	gw := gateway.New(cfg.GatewayURL, cfg.AttemptTimeout, cfg.GatewayConcurrency)
	engine := delivery.New(delivery.Config{
		CallbackURL:        cfg.PublicURL + "/callbacks/delivery",
		GatewayConcurrency: cfg.GatewayConcurrency,
		BackoffBase:        cfg.BackoffBase,
		BackoffCapHigh:     cfg.BackoffCapHigh,
		BackoffCapNormal:   cfg.BackoffCapNormal,
		RetryAfterJitter:   cfg.RetryAfterJitter,
		LateAfter:          cfg.LateAfter,
		AttemptTimeout:     cfg.AttemptTimeout,
	}, st, gw, log)

	// Resume whatever the previous process left unfinished.
	tokens, interrupted, err := st.Recover(context.Background(), time.Now())
	if err != nil {
		st.Close()
		return nil, fmt.Errorf("recover: %w", err)
	}
	if len(tokens) > 0 || interrupted > 0 {
		log.Info("recovered after restart", "devices_with_pending", len(tokens), "interrupted_attempts", interrupted)
	}
	for _, t := range tokens {
		engine.Wake(t)
	}

	return &App{
		store:  st,
		engine: engine,
		api:    api.New(st, engine, provisioner(cfg.AutoProvision), cfg.LateAfter, log),
	}, nil
}

func (a *App) ServeHTTP(w http.ResponseWriter, r *http.Request) { a.api.ServeHTTP(w, r) }

// Shutdown stops gracefully: /notify refuses new Events, in-flight Attempts
// finish and are recorded, then the store closes. Whatever is still in flight
// when ctx ends is abandoned and re-sent on restart.
func (a *App) Shutdown(ctx context.Context) error {
	a.api.Drain()
	err := a.engine.Drain(ctx)
	if cerr := a.store.Close(); err == nil {
		err = cerr
	}
	return err
}

// Close stops abruptly, like a crash: in-flight Attempts are abandoned and
// re-sent by the next instance (docs/adr/0001).
func (a *App) Close() error {
	a.engine.Stop()
	return a.store.Close()
}
