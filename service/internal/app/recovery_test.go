package app_test

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"
)

func TestDeliveriesSurviveACrash(t *testing.T) {
	gw := newFakeGateway(t)
	cfg := testConfig(t, gw)
	// The crash comes milliseconds after the push is sent, well inside this
	// timeout. Keep it short: the restarted instance holds the interrupted
	// Delivery until the timeout has passed before re-sending (docs/adr/0001).
	cfg.Delivery.AttemptTimeout = time.Second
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
	cfg.Delivery.AttemptTimeout = 5 * time.Second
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
	// Probe until /notify refuses. Probes go to a user with no Devices: one
	// that lands before draining starts is legitimately accepted, and must
	// not add a Delivery to the device under test.
	var refusedID string
	probes := 0
	waitUntil(t, func() bool {
		probes++
		id := fmt.Sprintf("evt_probe_%d", probes)
		code, _ := first.do("POST", "/notify", event(id, "user_without_devices", "high"))
		if code == http.StatusServiceUnavailable {
			refusedID = id
			return true
		}
		return false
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
	if code, _ := second.do("GET", "/events/"+refusedID, nil); code != http.StatusNotFound {
		t.Fatalf("refused %s: GET /events gave %d, want 404 (never stored)", refusedID, code)
	}
}

func TestPushThatLandedDuringACrashIsNotResent(t *testing.T) {
	gw := newFakeGateway(t)
	pub := newFront(t)
	cfg := testConfig(t, gw)
	cfg.Delivery.AttemptTimeout = time.Second // the gateway answers well within this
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
	cfg.Delivery.AttemptTimeout = time.Second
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

// A wall clock that steps back after a crash makes the interrupted Attempt's
// stored start time look like it is in the future. The hold must still last
// at most one Attempt timeout, not until the clock catches up.
func TestInterruptedHoldIsBoundedWhenTheClockStepsBack(t *testing.T) {
	gw := newFakeGateway(t)
	cfg := testConfig(t, gw)
	cfg.Delivery.AttemptTimeout = time.Second
	first := startService(t, cfg)
	first.registerDevice("user_42", "tok_phone")
	gw.Script("tok_phone", reply{status: http.StatusAccepted, hang: time.Minute}) // dropped

	first.notify(event("evt_1", "user_42", "high"))
	waitUntil(t, func() bool { return len(gw.Seen()) == 1 })
	first.crash()

	db, err := sql.Open("sqlite", cfg.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	// As seen by a clock that is now an hour behind.
	if _, err := db.Exec(`UPDATE attempts SET started_at = started_at + ? WHERE outcome IS NULL`,
		time.Hour.Milliseconds()); err != nil {
		t.Fatal(err)
	}
	db.Close()

	startService(t, cfg)
	gw.WaitAccepted(1) // fails after 10s if the hold waits for the clock
	if got := gw.AcceptedFor("tok_phone"); !slices.Equal(got, []string{"evt_1"}) {
		t.Fatalf("device received %v, want [evt_1]", got)
	}
}

func TestStoreStaysUsableUntilCloseAfterShutdown(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("user_42", "tok_phone")
	svc.notify(event("evt_1", "user_42", "high"))
	gw.WaitAccepted(1)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := svc.app.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	// The HTTP server is still finishing requests at this point: a late
	// gateway callback and an operator's lookup must still be served.
	if code, out := svc.do("POST", "/callbacks/delivery", map[string]string{
		"event_id": "evt_1", "device_token": "tok_phone", "status": "delivered",
	}); code != http.StatusOK {
		t.Fatalf("callback after Shutdown: %d %v, want 200", code, out)
	}
	if code, _ := svc.do("GET", "/events/evt_1", nil); code != http.StatusOK {
		t.Fatalf("GET /events after Shutdown: %d, want 200", code)
	}
}
