package util

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	"golang.org/x/time/rate"

	"github.com/hashicorp/go-retryablehttp"
	selfhostederrors "github.com/jetstack/version-checker/pkg/client/selfhosted/errors"
)

// ErrRateLimited is returned when a host is currently in a backoff period or
// when waiting for capacity would exceed the configured maximum. No request
// was issued, so callers must not count it as a successful lookup.
var ErrRateLimited = errors.New("registry host rate limit exceeded")

const (
	// DefaultMaxConcurrent is the number of simultaneous lookups that may be
	// in flight against a single registry host by default.
	DefaultMaxConcurrent = 8
	// DefaultMaxWait bounds how long a caller will wait for per-host capacity
	// (including an upstream directed backoff) before being rejected. Keeping
	// this small stops a single rate limited registry from holding reconcile
	// workers hostage; the lookup is retried on the next reconcile instead.
	DefaultMaxWait = 5 * time.Second
	// DefaultMinBackoff is the initial cooldown applied after an upstream rate
	// limit response.
	DefaultMinBackoff = time.Second
	// DefaultMaxBackoff caps the effective (server directed) backoff period.
	DefaultMaxBackoff = 10 * time.Minute
)

// HostLimiterOptions configures a HostLimiter.
type HostLimiterOptions struct {
	Logger *logrus.Entry

	// RateLimit is the minimum interval between requests to a single host.
	// Zero disables request rate limiting (the concurrency cap still applies).
	RateLimit time.Duration
	// Burst is the maximum number of requests that may be issued back to back
	// to a single host once its token bucket is full.
	Burst int
	// MaxConcurrent is the maximum number of simultaneous lookups allowed
	// against a single host.
	MaxConcurrent int

	// MaxWait is the longest a caller will block waiting for a host before
	// being rejected with ErrRateLimited.
	MaxWait time.Duration
	// MinBackoff is the first cooldown applied after an upstream rate limit.
	MinBackoff time.Duration
	// MaxBackoff caps the cooldown applied after upstream rate limits.
	MaxBackoff time.Duration

	// Now is used to read the current time. It exists for tests.
	Now func() time.Time
}

// DefaultHostLimiterOptions returns the options used when none are supplied.
func DefaultHostLimiterOptions(log *logrus.Entry) HostLimiterOptions {
	return HostLimiterOptions{
		Logger:        log,
		MaxConcurrent: DefaultMaxConcurrent,
		MaxWait:       DefaultMaxWait,
		MinBackoff:    DefaultMinBackoff,
		MaxBackoff:    DefaultMaxBackoff,
	}
}

// HostLimiter enforces per-registry-host request quotas, concurrency limits
// and cooldown periods. State is kept independently for every host so that a
// rate limited registry never delays lookups against a different registry.
//
// A HostLimiter is safe for concurrent use, including its zero value, which
// behaves like DefaultHostLimiterOptions.
type HostLimiter struct {
	opts HostLimiterOptions

	mu    sync.Mutex
	hosts map[string]*hostState
}

type hostState struct {
	limiter *rate.Limiter
	sem     chan struct{}

	// retryAt is the end of the effective backoff period for this host.
	retryAt time.Time
	// failures counts consecutive upstream rate limit responses, used to grow
	// the backoff period in a bounded way.
	failures int
}

// NewHostLimiter builds a HostLimiter. Unset options are filled with their
// defaults, so a partial (or zero) HostLimiterOptions is valid.
func NewHostLimiter(opts HostLimiterOptions) *HostLimiter {
	defaults := DefaultHostLimiterOptions(opts.Logger)
	if opts.MaxConcurrent <= 0 {
		opts.MaxConcurrent = defaults.MaxConcurrent
	}
	if opts.Burst <= 0 {
		opts.Burst = 1
	}
	if opts.MaxWait <= 0 {
		opts.MaxWait = defaults.MaxWait
	}
	if opts.MinBackoff <= 0 {
		opts.MinBackoff = defaults.MinBackoff
	}
	if opts.MaxBackoff <= 0 {
		opts.MaxBackoff = defaults.MaxBackoff
	}
	if opts.MaxBackoff < opts.MinBackoff {
		opts.MaxBackoff = opts.MinBackoff
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}

	return &HostLimiter{
		opts:  opts,
		hosts: make(map[string]*hostState),
	}
}

// HostReservation represents a granted slot for one lookup against a host.
// It must be released once the lookup has completed (successfully or not) so
// that the concurrency slot is returned to the pool.
type HostReservation struct {
	state *hostState
	once  sync.Once
}

// Release returns the host concurrency slot held by the reservation. It is
// safe to call multiple times and on a nil reservation.
func (r *HostReservation) Release() {
	if r == nil || r.state == nil || r.state.sem == nil {
		return
	}
	r.once.Do(func() {
		<-r.state.sem
	})
}

// Acquire reserves capacity for one lookup against the given host. It returns
// ErrRateLimited (wrapping suitable context) when a request to this host was
// recently rate limited upstream and the effective backoff period cannot be
// waited out within MaxWait, or when capacity cannot be obtained within
// MaxWait.
//
// Acquire waits for the remaining backoff period rather than rejecting
// outright, so that traffic resumes in a bounded way once the upstream allows
// retries again. Other hosts have independent state and are never made to wait
// for this one.
//
// Callers must Release the returned reservation once the lookup is done. When
// an error is returned no capacity is held.
func (h *HostLimiter) Acquire(ctx context.Context, host string) (*HostReservation, error) {
	if h == nil {
		return &HostReservation{}, nil
	}

	state := h.state(host)

	// MaxWait bounds the total time a lookup may spend waiting, whether that is
	// for an upstream backoff to elapse or for a concurrency slot to free up.
	deadline := h.opts.Now().Add(h.opts.MaxWait)
	budget := func() time.Duration {
		return deadline.Sub(h.opts.Now())
	}

	// Honour an effective backoff period recorded for this host before taking a
	// concurrency slot, so a backing off host does not occupy workers. The loop
	// re-checks in case another lookup extends the cooldown while we wait.
	for {
		wait := h.Cooldown(host)
		if wait <= 0 {
			break
		}
		if remaining := budget(); wait > remaining {
			return nil, fmt.Errorf("%w: host %q backing off for %s exceeds max wait %s",
				ErrRateLimited, host, wait.Round(time.Millisecond), h.opts.MaxWait)
		}
		if err := sleep(ctx, wait); err != nil {
			return nil, err
		}
	}

	// Bound the number of simultaneous lookups against this host.
	if err := h.acquireSlot(ctx, state, budget()); err != nil {
		return nil, err
	}

	reservation := &HostReservation{state: state}

	// Reserve a rate limiter token, if rate limiting is enabled. This reuses
	// the same token bucket semantics as the retry backoff limiter.
	if state.limiter != nil {
		limiterReservation := state.limiter.Reserve()
		if !limiterReservation.OK() {
			reservation.Release()
			return nil, fmt.Errorf("%w: host %q has no rate limiter capacity", ErrRateLimited, host)
		}

		delay := limiterReservation.Delay()
		if delay > 0 {
			if remaining := budget(); delay > remaining {
				limiterReservation.Cancel()
				reservation.Release()
				return nil, fmt.Errorf("%w: host %q rate limit delay %s exceeds max wait %s",
					ErrRateLimited, host, delay.Round(time.Millisecond), h.opts.MaxWait)
			}
			if err := sleep(ctx, delay); err != nil {
				// Give the reserved token back: the request was never issued.
				limiterReservation.Cancel()
				reservation.Release()
				return nil, err
			}
		}
	}

	return reservation, nil
}

func (h *HostLimiter) acquireSlot(ctx context.Context, state *hostState, maxWait time.Duration) error {
	select {
	case state.sem <- struct{}{}:
		return nil
	default:
	}

	if maxWait <= 0 {
		return fmt.Errorf("%w: timed out waiting %s for capacity",
			ErrRateLimited, h.opts.MaxWait)
	}

	timer := time.NewTimer(maxWait)
	defer timer.Stop()

	select {
	case state.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return fmt.Errorf("%w: timed out waiting %s for capacity",
			ErrRateLimited, h.opts.MaxWait)
	}
}

// Cooldown returns the remaining effective backoff period for a host.
func (h *HostLimiter) Cooldown(host string) time.Duration {
	if h == nil {
		return 0
	}
	h.mu.Lock()
	state, ok := h.hosts[host]
	var retryAt time.Time
	if ok {
		retryAt = state.retryAt
	}
	h.mu.Unlock()

	wait := retryAt.Sub(h.opts.Now())
	if wait <= 0 {
		return 0
	}
	if wait > h.opts.MaxBackoff {
		return h.opts.MaxBackoff
	}
	return wait
}

// Backoff records a cooldown for a host, capped at MaxBackoff. An existing,
// longer cooldown is never shortened, and other hosts are unaffected.
func (h *HostLimiter) Backoff(host string, d time.Duration) {
	if h == nil || d <= 0 {
		return
	}
	if d > h.opts.MaxBackoff {
		d = h.opts.MaxBackoff
	}

	state := h.state(host)
	until := h.opts.Now().Add(d)

	h.mu.Lock()
	if until.After(state.retryAt) {
		state.retryAt = until
	}
	h.mu.Unlock()
}

// BackoffFromResponse records a cooldown derived from an upstream response,
// reusing the existing HTTP backoff helper (which honours Retry-After and is
// capped by the configured maximum). It returns the applied duration.
func (h *HostLimiter) BackoffFromResponse(host string, attempt int, resp *http.Response) time.Duration {
	if h == nil {
		return 0
	}
	d := HTTPBackOff(h.opts.MinBackoff, h.opts.MaxBackoff, attempt, resp)
	h.Backoff(host, d)
	return d
}

// RecordRateLimit grows and applies the cooldown for a host after an upstream
// rate limit response. The growth is exponential between MinBackoff and
// MaxBackoff, using the shared HTTPBackOff helper.
func (h *HostLimiter) RecordRateLimit(host string) time.Duration {
	if h == nil {
		return 0
	}

	state := h.state(host)

	h.mu.Lock()
	state.failures++
	attempt := state.failures - 1
	h.mu.Unlock()

	d := HTTPBackOff(h.opts.MinBackoff, h.opts.MaxBackoff, attempt, nil)
	h.Backoff(host, d)

	h.log().WithFields(logrus.Fields{
		"host": host, "backoff": d, "attempt": attempt,
	}).Info("Upstream registry rate limited, backing off host")

	return d
}

// RecordRateLimitResponse grows and applies the cooldown for a host after an
// upstream response. Unlike RecordRateLimit it inspects the response, so a
// server supplied Retry-After (honoured by HTTPBackOff) is respected. Other
// hosts are unaffected.
func (h *HostLimiter) RecordRateLimitResponse(host string, resp *http.Response) time.Duration {
	if h == nil {
		return 0
	}

	state := h.state(host)

	h.mu.Lock()
	attempt := state.failures
	state.failures++
	h.mu.Unlock()

	d := HTTPBackOff(h.opts.MinBackoff, h.opts.MaxBackoff, attempt, resp)
	h.Backoff(host, d)

	h.log().WithFields(logrus.Fields{
		"host": host, "backoff": d, "attempt": attempt,
	}).Info("Upstream registry rate limited, backing off host")

	return d
}

// RecordSuccess notes that a request actually reached the upstream and was
// served. It resets the consecutive rate limit counter for the host, so a
// single later failure starts from the minimum backoff again rather than
// inheriting an escalated one.
//
// It deliberately does not cut an active cooldown short: a rate limit response
// is the registry's own statement of when it will accept traffic again, and
// honouring it is what keeps the controller within the real quota. Once the
// effective period elapses, bounded real traffic resumes automatically.
//
// Cache hits and lookups rejected by the limiter never call this, so they are
// not counted as successful upstream lookups.
func (h *HostLimiter) RecordSuccess(host string) {
	if h == nil {
		return
	}
	state := h.state(host)

	h.mu.Lock()
	state.failures = 0
	h.mu.Unlock()
}

func (h *HostLimiter) state(host string) *hostState {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.hosts == nil {
		h.hosts = make(map[string]*hostState)
	}
	if state, ok := h.hosts[host]; ok {
		if state.sem == nil {
			state.sem = make(chan struct{}, h.maxConcurrent())
		}
		return state
	}

	state := &hostState{
		sem: make(chan struct{}, h.maxConcurrent()),
	}
	if h.opts.RateLimit > 0 {
		burst := h.opts.Burst
		if burst <= 0 {
			burst = 1
		}
		state.limiter = rate.NewLimiter(rate.Every(h.opts.RateLimit), burst)
	}

	h.hosts[host] = state
	return state
}

func (h *HostLimiter) maxConcurrent() int {
	if h.opts.MaxConcurrent > 0 {
		return h.opts.MaxConcurrent
	}
	return DefaultMaxConcurrent
}

func (h *HostLimiter) log() *logrus.Entry {
	if h.opts.Logger != nil {
		return h.opts.Logger
	}
	return logrus.NewEntry(logrus.New())
}

// ImageHost extracts the registry host from an image URL the same way the
// registry client dispatcher does. Images without an explicit registry map to
// the default Docker Hub host, so unrelated images never share a limiter.
func ImageHost(imageURL string) string {
	if strings.Contains(imageURL, ".") || strings.Contains(imageURL, ":") {
		split := strings.SplitN(imageURL, "/", 2)
		if len(split) == 2 && split[0] != "" {
			return split[0]
		}
	}
	return "docker.io"
}

// IsRateLimited reports whether err looks like an upstream rate limit
// response, either because a registry client surfaced its HTTP status or
// because a client's error string mentions it.
func IsRateLimited(err error) bool {
	if err == nil {
		return false
	}

	var httpErr *selfhostederrors.HTTPError
	if errors.As(err, &httpErr) {
		return httpErr.StatusCode == http.StatusTooManyRequests ||
			httpErr.StatusCode == http.StatusServiceUnavailable
	}

	msg := err.Error()
	for _, match := range []string{
		"429 too many requests",
		"too many requests",
		"rate limit",
		"rate-limit",
		"ratelimit",
	} {
		if strings.Contains(strings.ToLower(msg), match) {
			return true
		}
	}

	return false
}

// CheckRetry mirrors retryablehttp.DefaultRetryPolicy, except that it never
// retries a request which the local per-host limiter rejected. A rejection
// means the host is in an effective backoff period: retrying immediately would
// either hammer the host or block a worker for the whole cooldown, and the
// controller will try again on its normal requeue.
func CheckRetry(ctx context.Context, resp *http.Response, err error) (bool, error) {
	if errors.Is(err, ErrRateLimited) {
		return false, nil
	}
	return retryablehttp.DefaultRetryPolicy(ctx, resp, err)
}

// sleep waits for d or until ctx is done.
func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
