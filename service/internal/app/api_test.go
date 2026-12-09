package app_test

import (
	"net/http"
	"strings"
	"testing"
)

func TestInvalidNotifyIsRejectedAndNotStored(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("user_42", "tok_phone")

	cases := map[string]map[string]string{
		"missing event_id":  {"recipient_user_id": "user_42", "priority": "high"},
		"missing recipient": {"event_id": "evt_bad", "priority": "high"},
		"unknown priority":  {"event_id": "evt_bad", "recipient_user_id": "user_42", "priority": "urgent"},
		"missing priority":  {"event_id": "evt_bad", "recipient_user_id": "user_42"},
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			if code, out := svc.do("POST", "/notify", body); code != http.StatusBadRequest {
				t.Fatalf("got %d %v, want 400", code, out)
			}
		})
	}
	if code, _ := svc.do("POST", "/notify", "not an object"); code != http.StatusBadRequest {
		t.Fatalf("non-object body: got %d, want 400", code)
	}

	// Nothing was stored: the same event_id, now valid, is new.
	if out := svc.notify(event("evt_bad", "user_42", "high")); out["duplicate"] != false {
		t.Fatalf("valid retry of a rejected event_id reported duplicate: %v", out)
	}
}

func TestOversizedRequestIsRejected(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	ev := event("evt_huge", "user_42", "high")
	ev["body"] = strings.Repeat("x", 100<<10) // 100 KiB shorthand in Go for 100 × 1024

	if code, _ := svc.do("POST", "/notify", ev); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("got %d, want 413", code)
	}
	if code, _ := svc.do("GET", "/events/evt_huge", nil); code != http.StatusNotFound {
		t.Fatalf("oversized event was stored (GET gave %d)", code)
	}
}
