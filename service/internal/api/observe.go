package api

import (
	"net/http"
	"time"

	"github.com/benmz/challenge-notifications/service/internal/store"
)

// check event by event_id X?".
func (a *API) eventHistory(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("event_id")
	h, found, err := a.store.History(r.Context(), id)
	if err != nil {
		a.log.Error("load history", "event_id", id, "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "could not load event"})
		return
	}
	if !found {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "no such event"})
		return
	}
	now := time.Now()
	deliveries := make([]map[string]any, 0, len(h.Deliveries))
	for _, d := range h.Deliveries {
		attempts := make([]map[string]any, 0, len(d.Attempts))
		for _, at := range d.Attempts {
			outcome := at.Outcome
			if outcome == "" {
				outcome = "in_flight"
			}
			attempts = append(attempts, map[string]any{
				"started_at":     timeOrNil(at.StartedAt),
				"finished_at":    timeOrNil(at.FinishedAt),
				"outcome":        outcome,
				"http_status":    zeroNil(at.HTTPStatus),
				"retry_after_ms": zeroNil(int(at.RetryAfter / time.Millisecond)),
				"error":          zeroNil(at.Err),
			})
		}
		entry := map[string]any{
			"device":       d.Token,
			"platform":     d.Platform,
			"state":        d.State,
			"delivered_at": timeOrNil(d.DeliveredAt),
			"confirmed_at": timeOrNil(d.ConfirmedAt),
			"ended_at":     timeOrNil(d.EndedAt),
			"attempts":     attempts,
		}
		if !d.DeliveredAt.IsZero() {
			lat := d.DeliveredAt.Sub(h.AcceptedAt)
			entry["latency_ms"] = lat.Milliseconds()
			entry["late"] = lat > a.lateAfter
		} else {
			entry["late"] = d.State == store.StatePending && now.Sub(h.AcceptedAt) > a.lateAfter
		}
		deliveries = append(deliveries, entry)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"event_id":          h.ID,
		"recipient_user_id": h.Recipient,
		"priority":          h.Priority,
		"title":             h.Title,
		"body":              h.Body,
		"occurred_at":       h.OccurredAt,
		"accepted_at":       timeOrNil(h.AcceptedAt),
		"deliveries":        deliveries,
	})
}

func (a *API) metrics(w http.ResponseWriter, r *http.Request) {
	m, err := a.store.Metrics(r.Context(), time.Now(), a.lateAfter)
	if err != nil {
		a.log.Error("compute metrics", "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "could not compute metrics"})
		return
	}
	byPriority := map[string]any{}
	for p, l := range m.ByPriority {
		byPriority[p] = map[string]any{"p50": l.P50.Milliseconds(), "p95": l.P95.Milliseconds(), "p99": l.P99.Milliseconds()}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"events_accepted":           m.EventsAccepted,
		"events_without_deliveries": m.EventsWithoutDeliveries,
		"deliveries":                m.Deliveries,
		"attempts":                  m.Attempts,
		"late":                      m.Late,
		"late_after_ms":             a.lateAfter.Milliseconds(),
		"latency_ms": map[string]any{
			"p50": m.P50.Milliseconds(), "p95": m.P95.Milliseconds(), "p99": m.P99.Milliseconds(),
		},
		"latency_ms_by_priority": byPriority,
	})
}

func timeOrNil(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UTC().Format(time.RFC3339Nano)
}

func zeroNil[T comparable](v T) any {
	var zero T
	if v == zero {
		return nil
	}
	return v
}
