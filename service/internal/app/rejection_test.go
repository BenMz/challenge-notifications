package app_test

import (
	"net/http"
	"slices"
	"testing"
)

func TestPermanentRejectionFailsTheDeliveryAndTheQueueMovesOn(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("nurse_ann", "tok_phone")
	gw.Script("tok_phone", reply{status: http.StatusRequestEntityTooLarge})

	svc.notify(event("evt_too_big", "nurse_ann", "normal"))
	svc.notify(event("evt_fall", "nurse_ann", "high"))

	gw.WaitAccepted(1)
	if got := gw.AcceptedFor("tok_phone"); !slices.Equal(got, []string{"evt_fall"}) {
		t.Fatalf("device received %v, want [evt_fall]", got)
	}
	var ev map[string]any
	waitUntil(t, func() bool {
		_, ev = svc.do("GET", "/events/evt_too_big", nil)
		return deliveryOf(ev, "tok_phone")["state"] == "failed"
	})
	_, m := svc.do("GET", "/metrics", nil)
	if m["deliveries"].(map[string]any)["failed"] != float64(1) {
		t.Fatalf("metrics deliveries = %v, want failed=1", m["deliveries"])
	}
}

func TestAnySuccessStatusCountsAsDelivered(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("user_42", "tok_phone")
	gw.Script("tok_phone", reply{status: http.StatusNoContent})

	svc.notify(event("evt_1", "user_42", "high"))
	svc.notify(event("evt_2", "user_42", "high"))

	waitUntil(t, func() bool { return len(gw.Seen()) >= 2 })
	_, ev := svc.do("GET", "/events/evt_1", nil)
	waitUntil(t, func() bool {
		_, ev = svc.do("GET", "/events/evt_2", nil)
		return deliveryOf(ev, "tok_phone")["state"] == "delivered"
	})
	ids := []string{}
	for _, p := range gw.Seen() {
		ids = append(ids, p.EventID)
	}
	if !slices.Equal(ids, []string{"evt_1", "evt_2"}) {
		t.Fatalf("gateway saw %v, want [evt_1 evt_2] (a 204 must not be re-sent)", ids)
	}
}

func TestCredentialRejectionKeepsRetrying(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("user_42", "tok_phone")
	gw.Script("tok_phone", reply{status: http.StatusForbidden}, reply{status: http.StatusUnauthorized})

	svc.notify(event("evt_1", "user_42", "high"))

	gw.WaitAccepted(1)
	if got := gw.AcceptedFor("tok_phone"); !slices.Equal(got, []string{"evt_1"}) {
		t.Fatalf("device received %v, want [evt_1] once credentials work again", got)
	}
}
