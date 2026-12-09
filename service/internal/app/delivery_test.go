package app_test

import (
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"
)

func TestAcceptedEventReachesRecipientDevice(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("user_42", "tok_phone")

	svc.notify(event("evt_1", "user_42", "high"))

	got := gw.WaitAccepted(1)
	p := got[0]
	if p.EventID != "evt_1" || p.DeviceToken != "tok_phone" || p.Platform != "ios" ||
		p.Priority != "high" || p.Title != "Fall detected, Room 14" {
		t.Fatalf("gateway got %+v", p)
	}
}

func TestRetriedEventIsDeliveredOnce(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("user_42", "tok_phone")

	// Upstream retries arrive concurrently, as they do from the load harness.
	var wg sync.WaitGroup
	duplicates := make(chan bool, 5)
	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out := svc.notify(event("evt_1", "user_42", "normal"))
			duplicates <- out["duplicate"] == true
		}()
	}
	wg.Wait()
	close(duplicates)
	dupCount := 0
	for d := range duplicates {
		if d {
			dupCount++
		}
	}
	if dupCount != 4 {
		t.Fatalf("%d of 5 submissions reported duplicate, want 4", dupCount)
	}

	// A later Event for the same Device is a barrier: once it is delivered,
	// any duplicate of evt_1 would already have been sent.
	svc.notify(event("evt_2", "user_42", "normal"))
	gw.WaitAccepted(2)
	if got := gw.AcceptedFor("tok_phone"); !slices.Equal(got, []string{"evt_1", "evt_2"}) {
		t.Fatalf("device received %v, want [evt_1 evt_2]", got)
	}
}

func TestTransientFailuresAreRetriedUntilDelivered(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("user_42", "tok_phone")
	gw.Script("tok_phone",
		reply{status: http.StatusServiceUnavailable},
		reply{status: http.StatusInternalServerError},
		reply{status: http.StatusAccepted, hang: time.Second}, // dropped: no answer within the attempt timeout
		reply{status: http.StatusTooManyRequests, retryAfter: "1"},
	)

	svc.notify(event("evt_1", "user_42", "high"))

	gw.WaitAccepted(1)
	seen := gw.Seen()
	if len(seen) != 5 {
		t.Fatalf("gateway saw %d pushes, want 5 (4 failures + 1 success)", len(seen))
	}
	if wait := seen[4].at.Sub(seen[3].at); wait < time.Second {
		t.Fatalf("retried %v after a 429 with Retry-After: 1, want >= 1s", wait)
	}
	if got := gw.AcceptedFor("tok_phone"); !slices.Equal(got, []string{"evt_1"}) {
		t.Fatalf("device received %v, want [evt_1]", got)
	}
}

func TestExpiredDeviceIsRemovedWithoutDroppingTheEvent(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("user_42", "tok_old_phone")
	svc.registerDevice("user_42", "tok_new_phone")
	gw.Script("tok_old_phone", reply{status: http.StatusGone})

	svc.notify(event("evt_1", "user_42", "high"))
	svc.notify(event("evt_2", "user_42", "normal"))
	gw.WaitAccepted(2)
	svc.notify(event("evt_3", "user_42", "normal"))
	gw.WaitAccepted(3)

	if got := gw.AcceptedFor("tok_new_phone"); !slices.Equal(got, []string{"evt_1", "evt_2", "evt_3"}) {
		t.Fatalf("other device received %v, want [evt_1 evt_2 evt_3]", got)
	}
	pushesToExpired := 0
	for _, p := range gw.Seen() {
		if p.DeviceToken == "tok_old_phone" {
			pushesToExpired++
		}
	}
	if pushesToExpired != 1 {
		t.Fatalf("expired device was pushed %d times, want 1 (the push that returned 410)", pushesToExpired)
	}
}

func TestRecipientOrderHoldsWhileEarlierEventIsRetried(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("user_42", "tok_phone")
	gw.Script("tok_phone",
		reply{status: http.StatusServiceUnavailable},
		reply{status: http.StatusServiceUnavailable},
		reply{status: http.StatusTooManyRequests, retryAfter: "0"},
	)

	svc.notify(event("evt_1", "user_42", "normal"))
	svc.notify(event("evt_2", "user_42", "high")) // Priority never reorders a Recipient's own Events
	svc.notify(event("evt_3", "user_42", "normal"))

	gw.WaitAccepted(3)
	if got := gw.AcceptedFor("tok_phone"); !slices.Equal(got, []string{"evt_1", "evt_2", "evt_3"}) {
		t.Fatalf("device received %v, want [evt_1 evt_2 evt_3]", got)
	}
}

func TestFlakyDeviceDoesNotHoldUpRecipientsOtherDevices(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("user_42", "tok_flaky")
	svc.registerDevice("user_42", "tok_good")
	gw.Script("tok_flaky", reply{status: http.StatusTooManyRequests, retryAfter: "1"})

	svc.notify(event("evt_1", "user_42", "normal"))
	svc.notify(event("evt_2", "user_42", "normal"))

	got := gw.WaitAccepted(4)
	order := make([]string, len(got))
	for i, p := range got {
		order[i] = p.DeviceToken + "/" + p.EventID
	}
	if i := slices.Index(order, "tok_good/evt_2"); i < 0 || i > slices.Index(order, "tok_flaky/evt_1") {
		t.Fatalf("acceptance order %v: good device waited for the flaky one", order)
	}
	if got := gw.AcceptedFor("tok_flaky"); !slices.Equal(got, []string{"evt_1", "evt_2"}) {
		t.Fatalf("flaky device received %v, want [evt_1 evt_2]", got)
	}
}

func TestDeliveryConfirmedByCallbackIsNotResent(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("user_42", "tok_phone")
	gw.Script("tok_phone", reply{acceptLost: true})

	svc.notify(event("evt_1", "user_42", "high"))
	gw.WaitAccepted(1)
	time.Sleep(500 * time.Millisecond) // past the attempt timeout and any retry

	if got := gw.AcceptedFor("tok_phone"); !slices.Equal(got, []string{"evt_1"}) {
		t.Fatalf("device received %v, want [evt_1] exactly once", got)
	}
}
