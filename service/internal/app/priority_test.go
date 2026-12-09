package app_test

import (
	"fmt"
	"net/http"
	"slices"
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
