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
	"net"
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
	Transient               // 5xx, 401/403 or network error: retry with backoff
	Timeout                 // no response in time: treat as dropped, retry
	Rejected                // other 4xx: this push will never succeed; stop retrying it
)

func (k Kind) String() string {
	return [...]string{"accepted", "expired", "rate_limited", "transient", "timeout", "rejected"}[k]
}

// Outcome is the classified result of one push.
type Outcome struct {
	Kind       Kind
	Status     int           // HTTP status, 0 if none
	RetryAfter time.Duration // set for RateLimited
	Err        error
	// MaybeLanded is set for a network error after the request may have
	// reached the gateway (a reset or a closed connection, not a failed
	// dial): the push may have been accepted, so retrying at once could
	// duplicate it. SentAt is when the request was sent.
	MaybeLanded bool
	SentAt      time.Time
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

	sent := time.Now()
	resp, err := c.http.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return Outcome{Kind: Timeout, Err: err}
		}
		var op *net.OpError
		neverSent := errors.As(err, &op) && op.Op == "dial"
		return Outcome{Kind: Transient, Err: err, MaybeLanded: !neverSent, SentAt: sent}
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return Outcome{Kind: Accepted, Status: resp.StatusCode}
	case resp.StatusCode == http.StatusGone:
		return Outcome{Kind: Expired, Status: resp.StatusCode}
	case resp.StatusCode == http.StatusTooManyRequests:
		return Outcome{Kind: RateLimited, Status: resp.StatusCode,
			RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"))}
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		// Our credentials, not this push: every Device is affected and fixing
		// the config recovers them all, so keep retrying rather than fail.
		return Outcome{Kind: Transient, Status: resp.StatusCode,
			Err: fmt.Errorf("gateway rejected our credentials (%d)", resp.StatusCode)}
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		return Outcome{Kind: Rejected, Status: resp.StatusCode,
			Err: fmt.Errorf("gateway rejected the push permanently (%d)", resp.StatusCode)}
	default:
		return Outcome{Kind: Transient, Status: resp.StatusCode,
			Err: fmt.Errorf("gateway returned %d", resp.StatusCode)}
	}
}

// parseRetryAfter reads both forms HTTP allows (RFC 9110): delay-seconds
// ("120") or an HTTP-date. A missing or unreadable header means one second,
// which clears the mock gateway's one-second rate-limit window. A date in the
// past means retry now. The engine caps long waits.
func parseRetryAfter(v string) time.Duration {
	if secs, err := strconv.Atoi(v); err == nil && secs >= 0 {
		return time.Duration(secs) * time.Second
	}
	if at, err := http.ParseTime(v); err == nil {
		return max(time.Until(at), 0)
	}
	return time.Second
}
