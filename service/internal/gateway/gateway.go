// Package gateway is the client for the push gateway (APNs/FCM/etc.). It hides
// HTTP and turns every response into an Outcome the delivery engine can act on.
package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"
)

// Kind classifies a gateway response.
type Kind int

const (
	Accepted    Kind = iota // 202: the push was accepted; the Delivery is Delivered
	Expired                 // 410: the token is permanently gone
	RateLimited             // 429: wait RetryAfter, then retry
	Transient               // 5xx or unexpected: retry with backoff
	Timeout                 // no response in time: treat as dropped, retry
)

func (k Kind) String() string {
	return [...]string{"accepted", "expired", "rate_limited", "transient", "timeout"}[k]
}

// Outcome is the classified result of one push.
type Outcome struct {
	Kind       Kind
	Status     int           // HTTP status, 0 if none
	RetryAfter time.Duration // set for RateLimited
	Err        error
}

// Push is one notification to one device.
type Push struct {
	EventID     string `json:"event_id"`
	DeviceToken string `json:"device_token"`
	Platform    string `json:"platform"`
	Priority    string `json:"priority"`
	Title       string `json:"title"`
	Body        string `json:"body"`
	CallbackURL string `json:"callback_url,omitempty"`
}

type Client struct {
	baseURL string
	timeout time.Duration
	http    *http.Client
}

// New returns a client. timeout bounds each push; keep it above the gateway's
// worst-case latency so that a timeout always means the push was dropped and
// a retry cannot produce a duplicate.
func New(baseURL string, timeout time.Duration, maxConns int) *Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = maxConns
	transport.MaxIdleConnsPerHost = maxConns
	return &Client{baseURL: baseURL, timeout: timeout, http: &http.Client{Transport: transport}}
}

// Send makes one push. The context aborts the call without an Outcome worth
// recording (the process is going away); callers check ctx.Err() first.
func (c *Client) Send(ctx context.Context, p Push) Outcome {
	body, err := json.Marshal(p)
	if err != nil {
		return Outcome{Kind: Transient, Err: err}
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/push", bytes.NewReader(body))
	if err != nil {
		return Outcome{Kind: Transient, Err: err}
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return Outcome{Kind: Timeout, Err: err}
		}
		return Outcome{Kind: Transient, Err: err}
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	switch {
	case resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusOK:
		return Outcome{Kind: Accepted, Status: resp.StatusCode}
	case resp.StatusCode == http.StatusGone:
		return Outcome{Kind: Expired, Status: resp.StatusCode}
	case resp.StatusCode == http.StatusTooManyRequests:
		return Outcome{Kind: RateLimited, Status: resp.StatusCode,
			RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"))}
	default:
		return Outcome{Kind: Transient, Status: resp.StatusCode,
			Err: fmt.Errorf("gateway returned %d", resp.StatusCode)}
	}
}

// parseRetryAfter reads a delay in seconds; anything else means one second.
func parseRetryAfter(v string) time.Duration {
	if secs, err := strconv.Atoi(v); err == nil && secs >= 0 {
		return time.Duration(secs) * time.Second
	}
	return time.Second
}
