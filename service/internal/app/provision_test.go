package app_test

import (
	"fmt"
	"slices"
	"testing"

	"github.com/benmz/challenge-notifications/service/internal/app"
)

func TestAutoProvisionOneGivesAnUnknownRecipientOneDevice(t *testing.T) {
	gw := newFakeGateway(t)
	cfg := testConfig(t, gw)
	cfg.AutoProvision = app.AutoProvisionOne
	svc := startService(t, cfg)

	svc.notify(event("evt_1", "user_42", "high"))
	svc.notify(event("evt_2", "user_42", "normal"))
	gw.WaitAccepted(2)

	if got := gw.AcceptedFor("auto_user_42"); !slices.Equal(got, []string{"evt_1", "evt_2"}) {
		t.Fatalf("auto-provisioned device received %v, want [evt_1 evt_2]; all: %+v", got, gw.Accepted())
	}
}

func TestAutoProvisionLeavesRecipientsWithDevicesAlone(t *testing.T) {
	gw := newFakeGateway(t)
	cfg := testConfig(t, gw)
	cfg.AutoProvision = app.AutoProvisionOne
	svc := startService(t, cfg)
	svc.registerDevice("user_42", "tok_real_phone")

	svc.notify(event("evt_1", "user_42", "high"))
	got := gw.WaitAccepted(1)
	if len(got) != 1 || got[0].DeviceToken != "tok_real_phone" {
		t.Fatalf("gateway got %+v, want only tok_real_phone", got)
	}
}

func TestAutoProvisionRandomGivesEachRecipientAStableOneToThreeDevices(t *testing.T) {
	gw := newFakeGateway(t)
	cfg := testConfig(t, gw)
	cfg.AutoProvision = app.AutoProvisionRandom
	svc := startService(t, cfg)

	const users = 30
	for i := range users {
		user := fmt.Sprintf("user_%02d", i)
		svc.notify(event("evt_a_"+user, user, "normal"))
		svc.notify(event("evt_b_"+user, user, "normal"))
	}
	waitUntil(t, func() bool {
		_, m := svc.do("GET", "/metrics", nil)
		d, _ := m["deliveries"].(map[string]any)
		return d["pending"] == nil && d["delivered"] != nil
	})

	countsSeen := map[int]bool{}
	for i := range users {
		user := fmt.Sprintf("user_%02d", i)
		_, a := svc.do("GET", "/events/evt_a_"+user, nil)
		_, b := svc.do("GET", "/events/evt_b_"+user, nil)
		na, nb := len(a["deliveries"].([]any)), len(b["deliveries"].([]any))
		if na < 1 || na > 3 || na != nb {
			t.Fatalf("%s got %d then %d devices, want the same 1..3 both times", user, na, nb)
		}
		countsSeen[na] = true
	}
	if len(countsSeen) != 3 {
		t.Fatalf("across %d users saw device counts %v, want all of 1, 2 and 3", users, countsSeen)
	}
}

func TestAutoProvisionOffAcceptsEventsForRecipientsWithoutDevices(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw)) // testConfig turns provisioning off

	svc.notify(event("evt_1", "user_nobody", "high"))
	_, ev := svc.do("GET", "/events/evt_1", nil)
	if d := ev["deliveries"].([]any); len(d) != 0 {
		t.Fatalf("deliveries = %v, want none", d)
	}
}
