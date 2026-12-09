package app_test

import (
	"net/http"
	"testing"
	"time"
)

func TestEventTimelineExplainsWhatHappened(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("user_42", "tok_old_phone")
	svc.registerDevice("user_42", "tok_phone")
	gw.Script("tok_old_phone", reply{status: http.StatusGone})
	gw.Script("tok_phone", reply{status: http.StatusServiceUnavailable})

	svc.notify(event("evt_1", "user_42", "high"))
	gw.WaitAccepted(1)

	var ev map[string]any
	waitUntil(t, func() bool {
		var code int
		code, ev = svc.do("GET", "/events/evt_1", nil)
		return code == http.StatusOK && deliveryOf(ev, "tok_phone")["state"] == "delivered" &&
			deliveryOf(ev, "tok_old_phone")["state"] == "expired"
	})
	if ev["recipient_user_id"] != "user_42" || ev["priority"] != "high" ||
		ev["occurred_at"] != "2026-05-23T18:53:49Z" || ev["accepted_at"] == nil {
		t.Fatalf("event fields: %v", ev)
	}
	attempts := deliveryOf(ev, "tok_phone")["attempts"].([]any)
	if len(attempts) != 2 {
		t.Fatalf("tok_phone attempts = %v, want 2", attempts)
	}
	first, second := attempts[0].(map[string]any), attempts[1].(map[string]any)
	if first["outcome"] != "transient" || first["http_status"] != float64(503) ||
		second["outcome"] != "delivered" || second["http_status"] != float64(202) {
		t.Fatalf("tok_phone attempts = %v, want transient(503) then delivered(202)", attempts)
	}
}

func TestUnknownEventIsNotFound(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	if code, _ := svc.do("GET", "/events/evt_nope", nil); code != http.StatusNotFound {
		t.Fatalf("got %d, want 404", code)
	}
}

func TestMetricsReportLateDeliveriesAndLatency(t *testing.T) {
	gw := newFakeGateway(t)
	cfg := testConfig(t, gw)
	cfg.Delivery.LateAfter = 500 * time.Millisecond
	svc := startService(t, cfg)
	svc.registerDevice("user_fast", "tok_fast")
	svc.registerDevice("user_slow", "tok_slow")
	gw.Script("tok_slow", reply{status: http.StatusTooManyRequests, retryAfter: "1"})

	svc.notify(event("evt_fast", "user_fast", "normal"))
	svc.notify(event("evt_slow", "user_slow", "normal"))
	gw.WaitAccepted(2)

	var m map[string]any
	waitUntil(t, func() bool {
		_, m = svc.do("GET", "/metrics", nil)
		d, _ := m["deliveries"].(map[string]any)
		return d["delivered"] == float64(2)
	})
	if m["events_accepted"] != float64(2) {
		t.Errorf("events_accepted = %v, want 2", m["events_accepted"])
	}
	if m["late"] != float64(1) {
		t.Errorf("late = %v, want 1 (only evt_slow, held by Retry-After: 1)", m["late"])
	}
	attempts := m["attempts"].(map[string]any)
	if attempts["rate_limited"] != float64(1) || attempts["delivered"] != float64(2) {
		t.Errorf("attempts = %v, want rate_limited=1 delivered=2", attempts)
	}
	lat := m["latency_ms"].(map[string]any)
	if p99 := lat["p99"].(float64); p99 < 1000 {
		t.Errorf("p99 = %vms, want >= 1000 (evt_slow waited 1s)", p99)
	}
	if p50 := lat["p50"].(float64); p50 >= 500 {
		t.Errorf("p50 = %vms, want < 500 (evt_fast went straight through)", p50)
	}
}

// deliveryOf finds a Device's Delivery in an /events response.
func deliveryOf(ev map[string]any, token string) map[string]any {
	list, _ := ev["deliveries"].([]any)
	for _, d := range list {
		if m := d.(map[string]any); m["device"] == token {
			return m
		}
	}
	return nil
}

func TestEventsWithNoDevicesAreCountedInMetrics(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw)) // auto-provisioning off
	svc.registerDevice("user_ok", "tok_ok")

	svc.notify(event("evt_nobody_1", "user_without_devices", "high"))
	svc.notify(event("evt_nobody_2", "user_without_devices", "normal"))
	svc.notify(event("evt_ok", "user_ok", "normal"))

	_, m := svc.do("GET", "/metrics", nil)
	if m["events_without_deliveries"] != float64(2) {
		t.Fatalf("events_without_deliveries = %v, want 2", m["events_without_deliveries"])
	}
}

func TestMetricsSplitLatencyByPriority(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("user_slow", "tok_slow")
	svc.registerDevice("user_fast", "tok_fast")
	gw.Script("tok_slow", reply{status: http.StatusAccepted, hang: 150 * time.Millisecond})

	svc.notify(event("evt_ping", "user_slow", "normal"))
	svc.notify(event("evt_fall", "user_fast", "high"))
	gw.WaitAccepted(2)

	_, m := svc.do("GET", "/metrics", nil)
	by, _ := m["latency_ms_by_priority"].(map[string]any)
	high, _ := by["high"].(map[string]any)
	normal, _ := by["normal"].(map[string]any)
	if high == nil || normal == nil {
		t.Fatalf("latency_ms_by_priority = %v, want high and normal", m["latency_ms_by_priority"])
	}
	if h, n := high["p95"].(float64), normal["p95"].(float64); h >= n || n < 150 {
		t.Fatalf("p95 high %vms, normal %vms: want high below normal, normal >= 150ms", h, n)
	}
}
