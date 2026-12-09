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
	GatewayURL    string
	PublicURL     string // this service's address, for delivery callbacks
	DBPath        string
	AutoProvision AutoProvision

	// Delivery is handed to the engine whole, so no setting can be dropped
	// on the way. The gateway client and the API read the few they share
	// (AttemptTimeout, GatewayConcurrency, LateAfter) from here too.
	// CallbackURL is derived from PublicURL.
	Delivery delivery.Config

	Logger *slog.Logger // nil discards logs
}

// DefaultConfig holds the production defaults agreed in the design.
func DefaultConfig() Config {
	return Config{
		GatewayURL:    "http://localhost:9000",
		PublicURL:     "http://localhost:8080",
		DBPath:        "./data/notifier.db",
		AutoProvision: AutoProvisionOff, // real behaviour; `make service` turns on "one" for local harness runs
		Delivery: delivery.Config{
			GatewayConcurrency: 256,
			AttemptTimeout:     4500 * time.Millisecond, // just above the mock gateway's 4s worst case; see SUBMISSION.md
			BackoffBase:        100 * time.Millisecond,
			BackoffCapHigh:     2 * time.Second,
			BackoffCapNormal:   10 * time.Second,
			RetryAfterJitter:   100 * time.Millisecond,
			RetryAfterCap:      60 * time.Second,
			LateAfter:          5 * time.Second,
		},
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
	dc := cfg.Delivery
	dc.CallbackURL = cfg.PublicURL + "/callbacks/delivery"
	gw := gateway.New(cfg.GatewayURL, dc.AttemptTimeout, dc.GatewayConcurrency)
	engine := delivery.New(dc, st, gw, log)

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
		api:    api.New(st, engine, provisioner(cfg.AutoProvision), dc.LateAfter, log),
	}, nil
}

func (a *App) ServeHTTP(w http.ResponseWriter, r *http.Request) { a.api.ServeHTTP(w, r) }

// Shutdown drains gracefully: /notify refuses new Events and in-flight
// Attempts finish and are recorded. Whatever is still in flight when ctx ends
// is abandoned and re-sent on restart. The store stays open, so callbacks and
// lookups still work while the HTTP server finishes; call Close after the
// server has stopped.
func (a *App) Shutdown(ctx context.Context) error {
	a.api.Drain()
	return a.engine.Drain(ctx)
}

// Close stops the engine (abruptly, if Shutdown wasn't called first: in-flight
// Attempts are abandoned and re-sent by the next instance, docs/adr/0001) and
// closes the store.
func (a *App) Close() error {
	a.engine.Stop()
	return a.store.Close()
}
