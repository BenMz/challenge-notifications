package app_test

import (
	"net/http"
	"testing"
	"time"
)

func TestRetryAfterAsAnHTTPDateIsHonoured(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("user_42", "tok_phone")
	// HTTP dates have one-second resolution, so "3s from now" means 2–3s.
	retryAt := time.Now().Add(3 * time.Second).UTC().Format(http.TimeFormat)
	gw.Script("tok_phone", reply{status: http.StatusTooManyRequests, retryAfter: retryAt})

	svc.notify(event("evt_1", "user_42", "high"))

	gw.WaitAccepted(1)
	seen := gw.Seen()
	if wait := seen[1].at.Sub(seen[0].at); wait < 2*time.Second {
		t.Fatalf("retried after %v, want >= 2s for Retry-After: %s", wait, retryAt)
	}
}

func TestVeryLongRetryAfterIsCapped(t *testing.T) {
	gw := newFakeGateway(t)
	cfg := testConfig(t, gw)
	cfg.Delivery.RetryAfterCap = 300 * time.Millisecond
	svc := startService(t, cfg)
	svc.registerDevice("user_42", "tok_phone")
	gw.Script("tok_phone", reply{status: http.StatusTooManyRequests, retryAfter: "3600"})

	svc.notify(event("evt_1", "user_42", "high"))

	gw.WaitAccepted(1)
	seen := gw.Seen()
	if wait := seen[1].at.Sub(seen[0].at); wait > 2*time.Second {
		t.Fatalf("retried after %v; a one-hour Retry-After should be capped at 300ms", wait)
	}
}
