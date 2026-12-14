// Command notifier runs the notification service.
//
// Configuration is environment variables only, each with a local default:
//
//	PORT=8080                       listen port
//	GATEWAY_URL=http://localhost:9000
//	PUBLIC_URL=http://localhost:8080   how the gateway reaches this service for delivery callbacks
//	DB_PATH=./data/notifier.db
//	GATEWAY_CONCURRENCY=256         max gateway calls in flight
//	ATTEMPT_TIMEOUT=4.5s            per push; must stay above the gateway's worst-case latency
//	AUTO_PROVISION_DEVICES=off      off | one | random: stand-in Devices for Recipients with none (load tests only)
//	LOG_LEVEL=info                  debug | info | warn | error
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/benmz/challenge-notifications/service/internal/app"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "notifier:", err)
		os.Exit(1)
	}
}

func run() error {
	var level slog.Level
	if err := level.UnmarshalText([]byte(env("LOG_LEVEL", "info"))); err != nil {
		return fmt.Errorf("LOG_LEVEL: %w", err)
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))

	port := env("PORT", "8080")
	cfg := app.DefaultConfig()
	cfg.GatewayURL = env("GATEWAY_URL", cfg.GatewayURL)
	cfg.PublicURL = env("PUBLIC_URL", "http://localhost:"+port)
	cfg.DBPath = env("DB_PATH", cfg.DBPath)
	cfg.AutoProvision = app.AutoProvision(env("AUTO_PROVISION_DEVICES", string(cfg.AutoProvision)))
	cfg.Logger = log
	switch cfg.AutoProvision {
	case app.AutoProvisionOne, app.AutoProvisionRandom, app.AutoProvisionOff:
	default:
		return fmt.Errorf("AUTO_PROVISION_DEVICES must be one, random or off, got %q", cfg.AutoProvision)
	}
	if v := os.Getenv("GATEWAY_CONCURRENCY"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			return fmt.Errorf("GATEWAY_CONCURRENCY must be a positive integer, got %q", v)
		}
		cfg.Delivery.GatewayConcurrency = n
	}

	if v := os.Getenv("ATTEMPT_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return fmt.Errorf("ATTEMPT_TIMEOUT must be a positive duration like 5s, got %q", v)
		}
		cfg.Delivery.AttemptTimeout = d
	}

	// Bind the port before anything touches the database. app.New runs crash
	// recovery and starts delivery workers; a second instance that cannot
	// get the port must exit before it marks the running instance's
	// in-flight Attempts interrupted or starts sending the same Deliveries.
	ln, err := net.Listen("tcp", ":"+port)
	if err != nil {
		return fmt.Errorf("listen on :%s: %w", port, err)
	}
	a, err := app.New(cfg)
	if err != nil {
		ln.Close()
		return err
	}
	srv := &http.Server{Handler: a, ReadHeaderTimeout: 5 * time.Second}

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	log.Info("notifier listening", "port", port, "gateway", cfg.GatewayURL, "db", cfg.DBPath,
		"auto_provision", cfg.AutoProvision, "gateway_concurrency", cfg.Delivery.GatewayConcurrency,
		"attempt_timeout", cfg.Delivery.AttemptTimeout.String())

	stop, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	select {
	case err := <-serveErr:
		_ = a.Close()
		return err
	case <-stop.Done():
	}

	// Graceful, in order: refuse new Events and let in-flight Attempts finish
	// and be recorded; then stop the HTTP server (late callbacks are still
	// recorded meanwhile); only then close the store. Anything left in flight
	// is re-sent on restart.
	log.Info("shutting down")
	// The drain must outlast an Attempt that just started, or a graceful
	// stop cuts it off and it is re-sent on restart (a duplicate if it landed).
	drainCtx, drainDone := context.WithTimeout(context.Background(), cfg.Delivery.AttemptTimeout+time.Second)
	defer drainDone()
	if err := a.Shutdown(drainCtx); err != nil {
		log.Warn("in-flight attempts abandoned; they will be re-sent on restart", "err", err)
	}
	httpCtx, httpDone := context.WithTimeout(context.Background(), 2*time.Second)
	defer httpDone()
	if err := srv.Shutdown(httpCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Warn("http shutdown", "err", err)
	}
	if err := a.Close(); err != nil {
		log.Warn("close store", "err", err)
	}
	log.Info("stopped")
	return nil
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
