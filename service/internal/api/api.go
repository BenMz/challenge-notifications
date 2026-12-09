// Package api is the service's HTTP interface. Handlers validate input, call
// the store, and wake the delivery engine; they never talk to the gateway.
package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/benmz/challenge-notifications/service/internal/store"
)

// Waker is the part of the delivery engine the API needs.
type Waker interface {
	Wake(token string)
}

// Provisioner returns stand-in Devices for a Recipient who has none
// (auto-provisioning); nil means none.
type Provisioner func(userID string) []store.Device

type API struct {
	store     *store.Store
	engine    Waker
	provision Provisioner
	lateAfter time.Duration
	log       *slog.Logger
	mux       *http.ServeMux
	draining  atomic.Bool
}

// Drain makes /notify refuse new Events (503) so the process can stop.
func (a *API) Drain() { a.draining.Store(true) }

// New returns the HTTP API. lateAfter is when a Delivery counts as Late.
func New(st *store.Store, engine Waker, provision Provisioner, lateAfter time.Duration, log *slog.Logger) *API {
	a := &API{store: st, engine: engine, provision: provision, lateAfter: lateAfter, log: log,
		mux: http.NewServeMux()}
	a.mux.HandleFunc("POST /notify", a.notify)
	a.mux.HandleFunc("POST /devices", a.registerDevice)
	a.mux.HandleFunc("DELETE /devices/{token}", a.removeDevice)
	a.mux.HandleFunc("POST /callbacks/delivery", a.confirmDelivery)
	a.mux.HandleFunc("GET /events/{event_id}", a.eventHistory)
	a.mux.HandleFunc("GET /metrics", a.metrics)
	a.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})
	return a
}

func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request) { a.mux.ServeHTTP(w, r) }

type notifyRequest struct {
	EventID         string `json:"event_id"`
	RecipientUserID string `json:"recipient_user_id"`
	Title           string `json:"title"`
	Body            string `json:"body"`
	Priority        string `json:"priority"`
	OccurredAt      string `json:"occurred_at"`
}

// validate returns a reason the request cannot be accepted, or "".
// An unknown priority is rejected rather than defaulted, so a fall can never
// silently become a normal Event.
func (r notifyRequest) validate() string {
	switch {
	case r.EventID == "":
		return "event_id is required"
	case r.RecipientUserID == "":
		return "recipient_user_id is required"
	case r.Priority != "high" && r.Priority != "normal":
		return `priority must be "high" or "normal"`
	}
	return ""
}

func (a *API) notify(w http.ResponseWriter, r *http.Request) {
	if a.draining.Load() {
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "shutting down, retry"})
		return
	}
	var req notifyRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if msg := req.validate(); msg != "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": msg})
		return
	}
	ev := store.Event{
		ID: req.EventID, Recipient: req.RecipientUserID, Title: req.Title, Body: req.Body,
		Priority: req.Priority, OccurredAt: req.OccurredAt, AcceptedAt: time.Now(),
	}
	var defaults []store.Device
	if a.provision != nil {
		defaults = a.provision(ev.Recipient)
	}
	res, err := a.store.AcceptEvent(r.Context(), ev, defaults)
	if err != nil {
		a.log.Error("accept event", "event_id", ev.ID, "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "could not accept event"})
		return
	}
	if res.Duplicate {
		if res.Existing.Recipient != ev.Recipient || res.Existing.Title != ev.Title ||
			res.Existing.Body != ev.Body || res.Existing.Priority != ev.Priority {
			a.log.Warn("duplicate event_id with a different body; keeping the original",
				"event_id", ev.ID, "recipient", res.Existing.Recipient)
		} else {
			a.log.Info("duplicate event ignored", "event_id", ev.ID)
		}
	} else if len(res.Tokens) == 0 {
		a.log.Warn("event accepted but the recipient has no active devices; nobody will be notified",
			"event_id", ev.ID, "recipient", ev.Recipient, "priority", ev.Priority)
	} else {
		a.log.Info("event accepted", "event_id", ev.ID, "recipient", ev.Recipient,
			"priority", ev.Priority, "deliveries", len(res.Tokens))
	}
	for _, token := range res.Tokens {
		a.engine.Wake(token)
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"event_id": ev.ID, "duplicate": res.Duplicate})
}

type deviceRequest struct {
	UserID   string `json:"user_id"`
	Token    string `json:"token"`
	Platform string `json:"platform"`
}

func (a *API) registerDevice(w http.ResponseWriter, r *http.Request) {
	var req deviceRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	switch {
	case req.Token == "":
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "token is required"})
		return
	case req.UserID == "":
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "user_id is required"})
		return
	case !validPlatforms[req.Platform]:
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": `platform must be "ios", "android" or "web"`})
		return
	}
	err := a.store.RegisterDevice(r.Context(),
		store.Device{Token: req.Token, UserID: req.UserID, Platform: req.Platform}, time.Now())
	if err != nil {
		a.log.Error("register device", "device", req.Token, "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "could not register device"})
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"token": req.Token})
}

var validPlatforms = map[string]bool{"ios": true, "android": true, "web": true}

func (a *API) removeDevice(w http.ResponseWriter, r *http.Request) {
	token := r.PathValue("token")
	found, err := a.store.RemoveDevice(r.Context(), token, time.Now())
	if err != nil {
		a.log.Error("remove device", "device", token, "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "could not remove device"})
		return
	}
	if !found {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "no such device"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"token": token, "removed": true})
}

type callbackRequest struct {
	EventID     string `json:"event_id"`
	DeviceToken string `json:"device_token"`
	Status      string `json:"status"`
}

// confirmDelivery handles the gateway's delivery callback.
func (a *API) confirmDelivery(w http.ResponseWriter, r *http.Request) {
	var req callbackRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.EventID == "" || req.DeviceToken == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "event_id and device_token are required"})
		return
	}
	if req.Status != "delivered" {
		a.log.Warn("ignoring callback", "event_id", req.EventID, "device", req.DeviceToken, "status", req.Status)
		writeJSON(w, http.StatusOK, map[string]any{"ignored": true})
		return
	}
	found, err := a.store.ConfirmDelivery(r.Context(), req.EventID, req.DeviceToken, time.Now())
	if err != nil {
		a.log.Error("confirm delivery", "event_id", req.EventID, "device", req.DeviceToken, "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "could not record confirmation"})
		return
	}
	if !found {
		a.log.Warn("callback for unknown delivery", "event_id", req.EventID, "device", req.DeviceToken)
	}
	writeJSON(w, http.StatusOK, map[string]any{"confirmed": found})
}

// maxBodyBytes bounds every request body. Alerts are a few hundred bytes;
// this is generous but stops one request from exhausting memory.
const maxBodyBytes = 64 << 10

// decodeJSON reads a size-limited JSON body into v. On failure it writes the
// response (413 if too large, 400 otherwise) and returns false.
func decodeJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(v)
	if err == nil {
		return true
	}
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		writeJSON(w, http.StatusRequestEntityTooLarge,
			map[string]any{"error": fmt.Sprintf("body larger than %d bytes", maxBodyBytes)})
		return false
	}
	writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid json"})
	return false
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
