package app_test

import (
	"context"
	"net/http"
	"slices"
	"testing"
	"time"
)

func TestDeliveriesSurviveACrash(t *testing.T) {
	gw := newFakeGateway(t)
	cfg := testConfig(t, gw)
	cfg.AttemptTimeout = 10 * time.Second // the crash happens mid-Attempt, not at its timeout
	first := startService(t, cfg)
	first.registerDevice("user_42", "tok_phone")
	gw.Script("tok_phone", reply{status: http.StatusAccepted, hang: time.Minute})

	first.notify(event("evt_1", "user_42", "high"))
	first.notify(event("evt_2", "user_42", "normal"))
	waitUntil(t, func() bool { return len(gw.Seen()) == 1 }) // evt_1 is in flight
	first.crash()

	second := startService(t, cfg) // same database file
	gw.WaitAccepted(2)
	if got := gw.AcceptedFor("tok_phone"); !slices.Equal(got, []string{"evt_1", "evt_2"}) {
		t.Fatalf("after restart the device received %v, want [evt_1 evt_2]", got)
	}

	_, ev := second.do("GET", "/events/evt_1", nil)
	attempts := deliveryOf(ev, "tok_phone")["attempts"].([]any)
	if outcome := attempts[0].(map[string]any)["outcome"]; outcome != "interrupted" {
		t.Fatalf("first attempt outcome = %v, want interrupted", outcome)
	}
}

func TestGracefulShutdownFinishesInFlightAttemptsAndRefusesNewEvents(t *testing.T) {
	gw := newFakeGateway(t)
	cfg := testConfig(t, gw)
	cfg.AttemptTimeout = 5 * time.Second
	first := startService(t, cfg)
	first.registerDevice("user_42", "tok_phone")
	gw.Script("tok_phone", reply{status: http.StatusAccepted, hang: 300 * time.Millisecond})

	first.notify(event("evt_1", "user_42", "high"))
	waitUntil(t, func() bool { return len(gw.Seen()) == 1 }) // evt_1 is in flight

	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		done <- first.app.Shutdown(ctx)
	}()
	waitUntil(t, func() bool {
		code, _ := first.do("POST", "/notify", event("evt_refused", "user_42", "high"))
		return code == http.StatusServiceUnavailable
	})
	if err := <-done; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	// The in-flight Attempt was recorded, so a new instance does not re-send it,
	// and the refused Event was never stored.
	second := startService(t, cfg)
	second.notify(event("evt_2", "user_42", "normal"))
	gw.WaitAccepted(2)
	time.Sleep(100 * time.Millisecond)
	if got := gw.AcceptedFor("tok_phone"); !slices.Equal(got, []string{"evt_1", "evt_2"}) {
		t.Fatalf("device received %v, want [evt_1 evt_2]", got)
	}
}

func TestPushThatLandedDuringACrashIsNotResent(t *testing.T) {
	gw := newFakeGateway(t)
	pub := newFront(t)
	cfg := testConfig(t, gw)
	cfg.AttemptTimeout = time.Second // the gateway answers well within this
	first := startBehind(t, pub, cfg)
	first.registerDevice("user_42", "tok_phone")
	// The push lands 500ms after it was sent, after the crash below.
	gw.Script("tok_phone", reply{landAfter: 500 * time.Millisecond})

	first.notify(event("evt_1", "user_42", "high"))
	waitUntil(t, func() bool { return len(gw.Seen()) == 1 })
	pub.down()
	first.crash()
	startBehind(t, pub, cfg) // restarts at once; the late callback reaches it

	gw.WaitAccepted(1)
	time.Sleep(1500 * time.Millisecond) // past the interrupted Attempt's timeout
	if got := gw.AcceptedFor("tok_phone"); !slices.Equal(got, []string{"evt_1"}) {
		t.Fatalf("device received %v, want [evt_1] exactly once", got)
	}
}

func TestPushLostDuringACrashIsResentAfterItsTimeout(t *testing.T) {
	gw := newFakeGateway(t)
	pub := newFront(t)
	cfg := testConfig(t, gw)
	cfg.AttemptTimeout = time.Second
	first := startBehind(t, pub, cfg)
	first.registerDevice("user_42", "tok_phone")
	gw.Script("tok_phone", reply{status: http.StatusAccepted, hang: time.Minute}) // dropped

	first.notify(event("evt_1", "user_42", "high"))
	waitUntil(t, func() bool { return len(gw.Seen()) == 1 })
	pub.down()
	first.crash()
	startBehind(t, pub, cfg)

	gw.WaitAccepted(1)
	if got := gw.AcceptedFor("tok_phone"); !slices.Equal(got, []string{"evt_1"}) {
		t.Fatalf("device received %v, want [evt_1]", got)
	}
}
