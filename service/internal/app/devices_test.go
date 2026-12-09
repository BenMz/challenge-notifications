package app_test

import (
	"net/http"
	"slices"
	"testing"
	"time"
)

func TestRegisteringADeviceTwiceIsANoOp(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("user_42", "tok_phone")
	svc.registerDevice("user_42", "tok_phone")

	svc.notify(event("evt_1", "user_42", "high"))
	svc.notify(event("evt_2", "user_42", "high"))
	gw.WaitAccepted(2)

	if got := gw.AcceptedFor("tok_phone"); !slices.Equal(got, []string{"evt_1", "evt_2"}) {
		t.Fatalf("device received %v, want [evt_1 evt_2]", got)
	}
}

func TestDeletedDeviceGetsNothingMore(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("user_42", "tok_lost_phone")
	svc.registerDevice("user_42", "tok_phone")
	// Keep evt_1 pending on the lost phone while it is deleted.
	gw.Script("tok_lost_phone", reply{status: http.StatusTooManyRequests, retryAfter: "1"})

	svc.notify(event("evt_1", "user_42", "high"))
	gw.WaitAccepted(1) // reached tok_phone; still retrying on tok_lost_phone
	if code, out := svc.do("DELETE", "/devices/tok_lost_phone", nil); code/100 != 2 {
		t.Fatalf("delete: %d %v", code, out)
	}
	svc.notify(event("evt_2", "user_42", "high"))
	gw.WaitAccepted(2)
	time.Sleep(1500 * time.Millisecond) // past the Retry-After

	if got := gw.AcceptedFor("tok_lost_phone"); len(got) != 0 {
		t.Fatalf("deleted device received %v, want nothing", got)
	}
	if got := gw.AcceptedFor("tok_phone"); !slices.Equal(got, []string{"evt_1", "evt_2"}) {
		t.Fatalf("remaining device received %v, want [evt_1 evt_2]", got)
	}
}

func TestDeviceMovedToAnotherUserOnlyGetsTheNewUsersEvents(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("nurse_ann", "tok_shared_phone")
	gw.Script("tok_shared_phone", reply{status: http.StatusTooManyRequests, retryAfter: "1"})

	svc.notify(event("evt_for_ann", "nurse_ann", "high")) // pending when the phone changes hands
	svc.registerDevice("nurse_bob", "tok_shared_phone")
	svc.notify(event("evt_for_bob", "nurse_bob", "high"))
	svc.notify(event("evt_for_ann_later", "nurse_ann", "high"))

	gw.WaitAccepted(1)
	time.Sleep(1500 * time.Millisecond) // past the Retry-After
	if got := gw.AcceptedFor("tok_shared_phone"); !slices.Equal(got, []string{"evt_for_bob"}) {
		t.Fatalf("moved device received %v, want [evt_for_bob]", got)
	}
}

func TestReRegisteredExpiredDeviceReceivesAgain(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("user_42", "tok_phone")
	gw.Script("tok_phone", reply{status: http.StatusGone})

	svc.notify(event("evt_1", "user_42", "high"))
	waitUntil(t, func() bool { return len(gw.Seen()) == 1 })
	time.Sleep(50 * time.Millisecond) // let the 410 be recorded

	svc.registerDevice("user_42", "tok_phone")
	svc.notify(event("evt_2", "user_42", "high"))

	gw.WaitAccepted(1)
	if got := gw.AcceptedFor("tok_phone"); !slices.Equal(got, []string{"evt_2"}) {
		t.Fatalf("re-registered device received %v, want [evt_2]", got)
	}
}

func TestDeviceRegistrationIsValidated(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	for name, body := range map[string]map[string]string{
		"missing token":    {"user_id": "user_42", "platform": "ios"},
		"missing user_id":  {"token": "tok", "platform": "ios"},
		"unknown platform": {"user_id": "user_42", "token": "tok", "platform": "symbian"},
	} {
		if code, _ := svc.do("POST", "/devices", body); code != http.StatusBadRequest {
			t.Errorf("%s: got %d, want 400", name, code)
		}
	}
}

func TestLate410DoesNotExpireATokenThatWasJustReRegistered(t *testing.T) {
	gw := newFakeGateway(t)
	svc := startService(t, testConfig(t, gw))
	svc.registerDevice("nurse_ann", "tok_shared_phone")
	// The old registration's push comes back 410, slowly (but inside the
	// 200ms test attempt timeout, so it really is a 410 and not a timeout).
	gw.Script("tok_shared_phone", reply{status: http.StatusGone, hang: 150 * time.Millisecond})

	svc.notify(event("evt_for_ann", "nurse_ann", "normal"))
	waitUntil(t, func() bool { return len(gw.Seen()) == 1 }) // in flight
	svc.registerDevice("nurse_bob", "tok_shared_phone")      // a fresh registration
	svc.notify(event("evt_for_bob", "nurse_bob", "high"))

	gw.WaitAccepted(1)
	if got := gw.AcceptedFor("tok_shared_phone"); !slices.Equal(got, []string{"evt_for_bob"}) {
		t.Fatalf("re-registered device received %v, want [evt_for_bob]", got)
	}
}
