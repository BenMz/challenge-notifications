package app_test

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestHighPriorityEventOvertakesOtherRecipientsBacklog(t *testing.T) {
	gw := newFakeGateway(t)
	gw.SetDefault(reply{status: http.StatusAccepted, hang: 20 * time.Millisecond}) // a slow gateway
	cfg := testConfig(t, gw)
	cfg.Delivery.GatewayConcurrency = 1 // so a backlog forms
	svc := startService(t, cfg)

	const backlog = 30
	for i := range backlog {
		user := fmt.Sprintf("user_%02d", i)
		svc.registerDevice(user, "tok_"+user)
		svc.notify(event("evt_marketing_"+user, user, "normal"))
	}
	svc.registerDevice("user_fall", "tok_nurse")
	alreadyAccepted := len(gw.Accepted())
	svc.notify(event("evt_fall", "user_fall", "high"))

	got := gw.WaitAccepted(backlog + 1)
	ids := make([]string, len(got))
	for i, p := range got {
		ids[i] = p.EventID
	}
	// At most the push holding the single slot, plus one racing the notify,
	// may finish before the fall.
	if pos := slices.Index(ids, "evt_fall"); pos > alreadyAccepted+2 {
		t.Fatalf("fall was accepted at position %d of %d; %d were done when it arrived",
			pos, len(ids), alreadyAccepted)
	}
}

// Priority takes precedence within a Recipient too (docs/adr/0005): a high
// Event overtakes that Recipient's pending normal Events. Order still holds
// within each Priority.

func TestHighPriorityEventOvertakesRecipientsOwnBacklog(t *testing.T) {
	gw := newFakeGateway(t)
	gw.SetDefault(reply{status: http.StatusAccepted, hang: 50 * time.Millisecond})
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("nurse_ann", "tok_phone")

	for i := 1; i <= 6; i++ {
		svc.notify(event(fmt.Sprintf("evt_ping_%d", i), "nurse_ann", "normal"))
	}
	svc.notify(event("evt_fall", "nurse_ann", "high"))

	gw.WaitAccepted(7)
	got := gw.AcceptedFor("tok_phone")
	// The ping in flight when the fall arrived, and possibly the next one
	// racing the notify, may finish first; no more.
	if pos := slices.Index(got, "evt_fall"); pos > 2 {
		t.Fatalf("fall was delivered at position %d: %v", pos, got)
	}
}

func TestOrderHoldsWithinEachPriority(t *testing.T) {
	gw := newFakeGateway(t)
	gw.SetDefault(reply{status: http.StatusAccepted, hang: 30 * time.Millisecond})
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("nurse_ann", "tok_phone")

	for _, ev := range [][2]string{
		{"evt_n1", "normal"}, {"evt_n2", "normal"}, {"evt_h1", "high"},
		{"evt_n3", "normal"}, {"evt_h2", "high"}, {"evt_n4", "normal"}, {"evt_h3", "high"},
	} {
		svc.notify(event(ev[0], "nurse_ann", ev[1]))
	}

	gw.WaitAccepted(7)
	var high, normal []string
	for _, id := range gw.AcceptedFor("tok_phone") {
		if strings.HasPrefix(id, "evt_h") {
			high = append(high, id)
		} else {
			normal = append(normal, id)
		}
	}
	if !slices.Equal(high, []string{"evt_h1", "evt_h2", "evt_h3"}) ||
		!slices.Equal(normal, []string{"evt_n1", "evt_n2", "evt_n3", "evt_n4"}) {
		t.Fatalf("high %v, normal %v: each must keep acceptance order", high, normal)
	}
}

func TestHighPriorityEventIsNotHeldBehindANormalOneBackingOff(t *testing.T) {
	gw := newFakeGateway(t)
	cfg := testConfig(t, gw)
	cfg.Delivery.BackoffBase = 2 * time.Second // a long wait after each failure
	cfg.Delivery.BackoffCapNormal = 2 * time.Second
	svc := startService(t, cfg)
	svc.registerDevice("nurse_ann", "tok_phone")
	gw.Script("tok_phone", reply{status: http.StatusServiceUnavailable})

	svc.notify(event("evt_ping", "nurse_ann", "normal"))
	waitUntil(t, func() bool { return len(gw.Seen()) == 1 }) // failed; now backing off
	start := time.Now()
	svc.notify(event("evt_fall", "nurse_ann", "high"))

	gw.WaitAccepted(1)
	if got := gw.AcceptedFor("tok_phone"); got[0] != "evt_fall" {
		t.Fatalf("delivered %v first, want evt_fall", got)
	}
	if took := time.Since(start); took > 500*time.Millisecond {
		t.Fatalf("fall took %v; it waited out the ping's backoff", took)
	}
}
