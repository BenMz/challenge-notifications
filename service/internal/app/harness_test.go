package app_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/benmz/challenge-notifications/service/internal/app"
)

// push is what the fake gateway received in one /push call.
type push struct {
	EventID     string `json:"event_id"`
	DeviceToken string `json:"device_token"`
	Platform    string `json:"platform"`
	Priority    string `json:"priority"`
	Title       string `json:"title"`
	Body        string `json:"body"`
	CallbackURL string `json:"callback_url"`

	at time.Time // when the gateway received it
}

// reply is one scripted gateway response.
type reply struct {
	status     int
	retryAfter string        // Retry-After header, if set
	hang       time.Duration // sleep before replying (simulates a drop)
	// acceptLost: the gateway accepts the push and fires the delivery
	// callback, but its response never reaches the service.
	acceptLost bool
	// landAfter: like the real mock gateway, the push is accepted (and the
	// callback fired) after this delay even if the service has hung up.
	landAfter time.Duration
	// acceptReset: the gateway accepts the push, then the connection is
	// reset before the response is sent; the callback follows 50ms later,
	// like the real gateway's callback delay.
	acceptReset bool
}

// fakeGateway is the push gateway at the system boundary. Each token gets a
// queue of scripted replies; once the queue is empty it answers 202.
// It records only pushes it accepted (202), which is what "delivered" means.
type fakeGateway struct {
	t      *testing.T
	srv    *httptest.Server
	mu     sync.Mutex
	script map[string][]reply
	dflt   reply  // answer once a token's script is empty
	got    []push // accepted pushes, in acceptance order
	seen   []push // every push received, in arrival order
	notify chan struct{}
}

func newFakeGateway(t *testing.T) *fakeGateway {
	t.Helper()
	g := &fakeGateway{t: t, script: map[string][]reply{}, dflt: reply{status: http.StatusAccepted},
		notify: make(chan struct{}, 1)}
	g.srv = httptest.NewServer(http.HandlerFunc(g.handle))
	t.Cleanup(g.srv.Close)
	return g
}

// newFakeGatewayAt starts a fake gateway on addr (host:port), for tests where
// the gateway comes up after the service is already sending to that address.
func newFakeGatewayAt(t *testing.T, addr string) *fakeGateway {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listen %s: %v", addr, err)
	}
	g := &fakeGateway{t: t, script: map[string][]reply{}, dflt: reply{status: http.StatusAccepted},
		notify: make(chan struct{}, 1)}
	g.srv = httptest.NewUnstartedServer(http.HandlerFunc(g.handle))
	g.srv.Listener.Close()
	g.srv.Listener = ln
	g.srv.Start()
	t.Cleanup(g.srv.Close)
	return g
}

func (g *fakeGateway) URL() string { return g.srv.URL }

// SetDefault sets the reply used once a token's script is empty.
func (g *fakeGateway) SetDefault(r reply) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.dflt = r
}

// Script queues replies for a token, answered in order before falling back to 202.
func (g *fakeGateway) Script(token string, replies ...reply) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.script[token] = append(g.script[token], replies...)
}

func (g *fakeGateway) handle(w http.ResponseWriter, r *http.Request) {
	var p push
	if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	p.at = time.Now()
	g.mu.Lock()
	g.seen = append(g.seen, p)
	rep := g.dflt
	if q := g.script[p.DeviceToken]; len(q) > 0 {
		rep, g.script[p.DeviceToken] = q[0], q[1:]
	}
	g.mu.Unlock()

	if rep.landAfter > 0 {
		time.Sleep(rep.landAfter) // deliberately ignores the caller hanging up
		g.accept(p)
		_ = g.postCallback(p) // fire-and-forget, like the real gateway
		w.WriteHeader(http.StatusAccepted)
		return
	}
	if rep.acceptReset {
		g.accept(p)
		go func() {
			time.Sleep(50 * time.Millisecond)
			_ = g.postCallback(p)
		}()
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			g.t.Errorf("hijack: %v", err)
			return
		}
		if tcp, ok := conn.(*net.TCPConn); ok {
			_ = tcp.SetLinger(0) // close with RST, not FIN
		}
		conn.Close()
		return
	}
	if rep.acceptLost {
		g.accept(p)
		if err := g.postCallback(p); err != nil {
			g.t.Errorf("callback: %v", err)
		}
		<-r.Context().Done() // the service gives up waiting
		return
	}
	if rep.hang > 0 {
		select {
		case <-time.After(rep.hang):
		case <-r.Context().Done():
			return
		}
	}
	if rep.retryAfter != "" {
		w.Header().Set("Retry-After", rep.retryAfter)
	}
	if rep.status == http.StatusAccepted {
		g.accept(p)
	}
	w.WriteHeader(rep.status)
	_, _ = w.Write([]byte(`{}`))
}

func (g *fakeGateway) accept(p push) {
	g.mu.Lock()
	g.got = append(g.got, p)
	g.mu.Unlock()
	select {
	case g.notify <- struct{}{}:
	default:
	}
}

// postCallback confirms delivery to the service, as the real gateway does.
func (g *fakeGateway) postCallback(p push) error {
	b, _ := json.Marshal(map[string]any{
		"event_id": p.EventID, "device_token": p.DeviceToken,
		"delivered_at": float64(time.Now().UnixMilli()) / 1000, "status": "delivered",
	})
	resp, err := http.Post(p.CallbackURL, "application/json", bytes.NewReader(b))
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("callback to %s: status %d", p.CallbackURL, resp.StatusCode)
	}
	return nil
}

// Accepted returns a snapshot of accepted pushes.
func (g *fakeGateway) Accepted() []push {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.got)
}

// Seen returns every push received, accepted or not, in arrival order.
func (g *fakeGateway) Seen() []push {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.seen)
}

// AcceptedFor returns the event_ids accepted for one token, in order.
func (g *fakeGateway) AcceptedFor(token string) []string {
	var ids []string
	for _, p := range g.Accepted() {
		if p.DeviceToken == token {
			ids = append(ids, p.EventID)
		}
	}
	return ids
}

// WaitAccepted blocks until at least n pushes were accepted, or fails the test.
func (g *fakeGateway) WaitAccepted(n int) []push {
	g.t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		if got := g.Accepted(); len(got) >= n {
			return got
		}
		select {
		case <-g.notify:
		case <-time.After(10 * time.Millisecond):
		case <-deadline:
			g.t.Fatalf("gateway accepted %d pushes, want %d: %+v", len(g.Accepted()), n, g.Accepted())
		}
	}
}

// service is one running instance of the notifier under test.
type service struct {
	t   *testing.T
	app *app.App
	srv *httptest.Server
}

// testConfig returns a config with fast timings so tests run in milliseconds.
func testConfig(t *testing.T, gw *fakeGateway) app.Config {
	cfg := app.DefaultConfig()
	cfg.GatewayURL = gw.URL()
	cfg.PublicURL = "" // startService points it at the test server
	cfg.DBPath = filepath.Join(t.TempDir(), "notifier.db")
	cfg.AutoProvision = app.AutoProvisionOff
	cfg.Delivery.AttemptTimeout = 200 * time.Millisecond
	cfg.Delivery.BackoffBase = time.Millisecond
	cfg.Delivery.BackoffCapHigh = 5 * time.Millisecond
	cfg.Delivery.BackoffCapNormal = 5 * time.Millisecond
	cfg.Delivery.RetryAfterJitter = time.Millisecond
	cfg.Logger = nil // discard
	return cfg
}

// startService starts an instance and serves its HTTP API.
func startService(t *testing.T, cfg app.Config) *service {
	t.Helper()
	s := &service{t: t}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.app.ServeHTTP(w, r)
	}))
	if cfg.PublicURL == "" {
		cfg.PublicURL = s.srv.URL
	}
	a, err := app.New(cfg)
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	s.app = a
	t.Cleanup(func() {
		s.srv.Close()
		_ = s.app.Close()
	})
	return s
}

func (s *service) do(method, path string, body any) (int, map[string]any) {
	s.t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, s.srv.URL+path, rd)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		s.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	out := map[string]any{}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func (s *service) registerDevice(user, token string) {
	s.t.Helper()
	if code, out := s.do("POST", "/devices", map[string]string{
		"user_id": user, "token": token, "platform": "ios",
	}); code/100 != 2 {
		s.t.Fatalf("register %s: %d %v", token, code, out)
	}
}

func event(id, user, priority string) map[string]string {
	return map[string]string{
		"event_id":          id,
		"recipient_user_id": user,
		"title":             "Fall detected, Room 14",
		"body":              "Please check immediately",
		"priority":          priority,
		"occurred_at":       "2026-05-23T18:53:49Z",
	}
}

func (s *service) notify(ev map[string]string) map[string]any {
	s.t.Helper()
	code, out := s.do("POST", "/notify", ev)
	if code != http.StatusAccepted {
		s.t.Fatalf("notify %s: got %d %v, want 202", ev["event_id"], code, out)
	}
	return out
}

// waitUntil polls cond for up to 5s.
func waitUntil(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met within 5s")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// crash stops the instance the way kill -9 would: no draining, in-flight
// Attempts are abandoned without being recorded.
func (s *service) crash() {
	s.t.Helper()
	s.srv.Close()
	_ = s.app.Close()
}

// front is a stable public address that forwards to whichever instance is
// currently running, like a fixed PUBLIC_URL across process restarts.
type front struct {
	srv *httptest.Server
	mu  sync.Mutex
	cur *app.App
}

func newFront(t *testing.T) *front {
	f := &front{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		a := f.cur
		f.mu.Unlock()
		if a == nil {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		a.ServeHTTP(w, r)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

// startBehind starts an instance whose public address is the front.
func startBehind(t *testing.T, f *front, cfg app.Config) *service {
	t.Helper()
	cfg.PublicURL = f.srv.URL
	s := startService(t, cfg)
	f.mu.Lock()
	f.cur = s.app
	f.mu.Unlock()
	return s
}

// down marks the front as having no running instance.
func (f *front) down() {
	f.mu.Lock()
	f.cur = nil
	f.mu.Unlock()
}
