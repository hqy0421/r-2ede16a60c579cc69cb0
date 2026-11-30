package util

import (
	"net/http"
)

// HostRoundTripper enforces per-host quotas and honours upstream backoff
// periods for the HTTP requests that actually leave the process. It is
// independent of the client dispatch layer, so every registry client (retry
// based or not) is covered.
//
// A request that is rejected by the limiter is failed locally without being
// sent upstream, which means it never amplifies pressure on a rate limited
// host. Requests to a different host are unaffected.
type HostRoundTripper struct {
	Base    http.RoundTripper
	Limiter *HostLimiter
}

// NewHostRoundTripper wraps base with per-host limiting using limiter.
func NewHostRoundTripper(base http.RoundTripper, limiter *HostLimiter) *HostRoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	return &HostRoundTripper{Base: base, Limiter: limiter}
}

func (t *HostRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil || t.Limiter == nil {
		return t.base().RoundTrip(req)
	}

	host := req.URL.Hostname()
	if host == "" {
		return t.base().RoundTrip(req)
	}

	reservation, err := t.Limiter.Acquire(req.Context(), host)
	if err != nil {
		return nil, err
	}
	defer reservation.Release()

	resp, err := t.base().RoundTrip(req)

	switch {
	case err != nil:
		if IsRateLimited(err) {
			t.Limiter.RecordRateLimit(host)
		}
	case resp != nil && isRateLimitStatus(resp.StatusCode):
		t.Limiter.RecordRateLimitResponse(host, resp)
	case resp != nil && resp.StatusCode < http.StatusInternalServerError:
		// The request reached upstream and was answered normally. Only then is
		// it a successful lookup; rejected and cached lookups never get here.
		t.Limiter.RecordSuccess(host)
	}

	return resp, err
}

func (t *HostRoundTripper) base() http.RoundTripper {
	if t.Base != nil {
		return t.Base
	}
	return http.DefaultTransport
}

func isRateLimitStatus(code int) bool {
	return code == http.StatusTooManyRequests || code == http.StatusServiceUnavailable
}
