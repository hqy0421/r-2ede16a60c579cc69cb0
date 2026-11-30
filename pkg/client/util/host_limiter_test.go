package util

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testHostLimiter(opts HostLimiterOptions) *HostLimiter {
	if opts.MinBackoff == 0 {
		opts.MinBackoff = 10 * time.Millisecond
	}
	if opts.MaxBackoff == 0 {
		opts.MaxBackoff = time.Second
	}
	if opts.MaxWait == 0 {
		opts.MaxWait = time.Second
	}
	if opts.MaxConcurrent == 0 {
		opts.MaxConcurrent = 2
	}
	return NewHostLimiter(opts)
}

func TestHostLimiterConcurrencyIsIsolatedPerHost(t *testing.T) {
	limiter := testHostLimiter(HostLimiterOptions{MaxConcurrent: 1})

	// Hold the only slot for host A.
	resA, err := limiter.Acquire(context.Background(), "a.example.com")
	if err != nil {
		t.Fatalf("unexpected error acquiring host A: %v", err)
	}
	defer resA.Release()

	// Host B must not inherit host A's saturation.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	resB, err := limiter.Acquire(ctx, "b.example.com")
	if err != nil {
		t.Fatalf("host B should not be blocked by host A: %v", err)
	}
	resB.Release()
}

func TestHostLimiterConcurrencyCap(t *testing.T) {
	limiter := testHostLimiter(HostLimiterOptions{MaxConcurrent: 2, MaxWait: 50 * time.Millisecond})

	res1, err := limiter.Acquire(context.Background(), "a.example.com")
	if err != nil {
		t.Fatal(err)
	}
	defer res1.Release()
	res2, err := limiter.Acquire(context.Background(), "a.example.com")
	if err != nil {
		t.Fatal(err)
	}
	defer res2.Release()

	// A third request must be rejected rather than exceeding the cap.
	_, err = limiter.Acquire(context.Background(), "a.example.com")
	if !errors.Is(err, ErrRateLimited) {
		t.Fatalf("expected ErrRateLimited, got %v", err)
	}

	// Once a slot is released the request can proceed.
	res1.Release()
	res3, err := limiter.Acquire(context.Background(), "a.example.com")
	if err != nil {
		t.Fatalf("expected slot after release, got %v", err)
	}
	res3.Release()
}

func TestHostLimiterBackoffIsolationAndResume(t *testing.T) {
	now := time.Now()
	limiter := testHostLimiter(HostLimiterOptions{
		MinBackoff: time.Minute,
		MaxBackoff: time.Hour,
		Now:        func() time.Time { return now },
	})

	limiter.RecordRateLimit("a.example.com")

	if limiter.Cooldown("a.example.com") <= 0 {
		t.Fatal("expected host A to be in backoff")
	}
	// A different host must not inherit the backoff.
	if got := limiter.Cooldown("b.example.com"); got != 0 {
		t.Fatalf("host B inherited host A's backoff: %s", got)
	}
	if _, err := limiter.Acquire(context.Background(), "a.example.com"); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("expected host A to be rejected during backoff, got %v", err)
	}
	if _, err := limiter.Acquire(context.Background(), "b.example.com"); err != nil {
		t.Fatalf("host B should still be usable: %v", err)
	}

	// While the server directed cooldown is active, the host stays rejected.
	now = now.Add(30 * time.Second)
	if _, err := limiter.Acquire(context.Background(), "a.example.com"); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("expected host A still backing off, got %v", err)
	}

	// After the effective period bounded traffic resumes.
	now = now.Add(2 * time.Minute)
	if _, err := limiter.Acquire(context.Background(), "a.example.com"); err != nil {
		t.Fatalf("expected host A to resume, got %v", err)
	}
}

func TestHostLimiterHonoursRetryAfter(t *testing.T) {
	now := time.Now()
	limiter := testHostLimiter(HostLimiterOptions{
		MinBackoff: time.Millisecond,
		MaxBackoff: time.Hour,
		Now:        func() time.Time { return now },
	})

	resp := &http.Response{
		StatusCode: http.StatusTooManyRequests,
		Header:     http.Header{"Retry-After": []string{"120"}},
	}
	limiter.RecordRateLimitResponse("a.example.com", resp)

	// The shared HTTPBackOff helper parses Retry-After.
	if got := limiter.Cooldown("a.example.com"); got != 120*time.Second {
		t.Fatalf("expected 120s cooldown from Retry-After, got %s", got)
	}
	if got := limiter.Cooldown("b.example.com"); got != 0 {
		t.Fatalf("host B inherited backoff: %s", got)
	}
}

func TestHostLimiterMaxBackoffCapsRetryAfter(t *testing.T) {
	now := time.Now()
	limiter := testHostLimiter(HostLimiterOptions{
		MinBackoff: time.Millisecond,
		MaxBackoff: time.Minute,
		Now:        func() time.Time { return now },
	})

	resp := &http.Response{
		StatusCode: http.StatusTooManyRequests,
		Header:     http.Header{"Retry-After": []string{"3600"}},
	}
	limiter.RecordRateLimitResponse("a.example.com", resp)

	if got := limiter.Cooldown("a.example.com"); got != time.Minute {
		t.Fatalf("expected cooldown capped at 1m, got %s", got)
	}
}

func TestHostLimiterRecordSuccessResetsEscalation(t *testing.T) {
	now := time.Now()
	limiter := testHostLimiter(HostLimiterOptions{
		MinBackoff: time.Minute,
		MaxBackoff: time.Hour,
		Now:        func() time.Time { return now },
	})

	// Repeated rate limits escalate the cooldown.
	limiter.RecordRateLimit("a.example.com")
	first := limiter.Cooldown("a.example.com")
	limiter.RecordRateLimit("a.example.com")
	second := limiter.Cooldown("a.example.com")
	if second <= first {
		t.Fatalf("expected backoff to grow, first=%s second=%s", first, second)
	}

	// A successful upstream request resets the escalation, so the next rate
	// limit starts from the minimum again. Move past the current cooldown, as
	// a real success only happens once traffic is allowed again.
	now = now.Add(3 * time.Minute)
	limiter.RecordSuccess("a.example.com")
	limiter.RecordRateLimit("a.example.com")
	if got := limiter.Cooldown("a.example.com"); got != first {
		t.Fatalf("expected backoff reset to %s after success, got %s", first, got)
	}
}

func TestHostLimiterBackoffWaitsThenResumes(t *testing.T) {
	// Default time source, short backoff: the host is unavailable during the
	// effective period and bounded traffic resumes once it elapses.
	limiter := testHostLimiter(HostLimiterOptions{
		MinBackoff: 40 * time.Millisecond,
		MaxBackoff: 40 * time.Millisecond,
		MaxWait:    time.Second,
	})

	limiter.RecordRateLimit("a.example.com")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := limiter.Acquire(ctx, "a.example.com"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected the caller to wait out the backoff, got %v", err)
	}

	start := time.Now()
	res, err := limiter.Acquire(context.Background(), "a.example.com")
	if err != nil {
		t.Fatalf("expected traffic to resume after the backoff elapsed: %v", err)
	}
	res.Release()
	if elapsed := time.Since(start); elapsed < 10*time.Millisecond {
		t.Fatalf("traffic resumed before the backoff elapsed (%s)", elapsed)
	}
}

func TestHostLimiterBackoffLongerThanMaxWaitIsRejected(t *testing.T) {
	limiter := testHostLimiter(HostLimiterOptions{
		MinBackoff: time.Hour,
		MaxBackoff: time.Hour,
		MaxWait:    time.Millisecond,
	})

	limiter.RecordRateLimit("a.example.com")

	_, err := limiter.Acquire(context.Background(), "a.example.com")
	if !errors.Is(err, ErrRateLimited) {
		t.Fatalf("expected ErrRateLimited when backoff exceeds max wait, got %v", err)
	}
}

func TestHostLimiterCancelledWaitReleasesSlot(t *testing.T) {
	limiter := testHostLimiter(HostLimiterOptions{MaxConcurrent: 1, MaxWait: time.Minute})

	res, err := limiter.Acquire(context.Background(), "a.example.com")
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, err := limiter.Acquire(ctx, "a.example.com")
		errCh <- err
	}()

	cancel()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled waiter did not return")
	}

	// The cancelled waiter must not have leaked capacity: releasing the holder
	// frees the single slot.
	res.Release()
	res2, err := limiter.Acquire(context.Background(), "a.example.com")
	if err != nil {
		t.Fatalf("slot was leaked by cancelled waiter: %v", err)
	}
	res2.Release()
}

func TestHostRoundTripperRejectsBackingOffHostWithoutSending(t *testing.T) {
	now := time.Now()
	limiter := testHostLimiter(HostLimiterOptions{
		MinBackoff: time.Hour,
		MaxBackoff: time.Hour,
		Now:        func() time.Time { return now },
	})
	limiter.RecordRateLimit("a.example.com")

	var calls int32
	base := roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		atomic.AddInt32(&calls, 1)
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})
	rt := NewHostRoundTripper(base, limiter)

	reqA, _ := http.NewRequest(http.MethodGet, "https://a.example.com/v2/tags", nil)
	if _, err := rt.RoundTrip(reqA); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("expected ErrRateLimited, got %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("request was sent upstream while backing off (calls=%d)", got)
	}

	// A different host is unaffected and reaches the base transport.
	reqB, _ := http.NewRequest(http.MethodGet, "https://b.example.com/v2/tags", nil)
	if _, err := rt.RoundTrip(reqB); err != nil {
		t.Fatalf("host B request failed: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("expected host B request to be sent, calls=%d", got)
	}
}

func TestHostRoundTripperRecordsRateLimitResponse(t *testing.T) {
	limiter := testHostLimiter(HostLimiterOptions{MinBackoff: time.Second, MaxBackoff: time.Minute})

	base := roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Header:     http.Header{"Retry-After": []string{"30"}},
			Body:       http.NoBody,
		}, nil
	})
	rt := NewHostRoundTripper(base, limiter)

	req, _ := http.NewRequest(http.MethodGet, "https://a.example.com/v2/tags", nil)
	if _, err := rt.RoundTrip(req); err != nil {
		t.Fatal(err)
	}

	if got := limiter.Cooldown("a.example.com"); got <= 0 {
		t.Fatal("expected a cooldown recorded from the 429 response")
	}
	if got := limiter.Cooldown("b.example.com"); got != 0 {
		t.Fatal("host B inherited backoff from host A")
	}
}

func TestHostRoundTripperConcurrentRequestsBoundedPerHost(t *testing.T) {
	limiter := testHostLimiter(HostLimiterOptions{MaxConcurrent: 2, MaxWait: 30 * time.Millisecond})

	var inFlight, maxInFlight int32
	release := make(chan struct{})
	base := roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		cur := atomic.AddInt32(&inFlight, 1)
		for {
			prev := atomic.LoadInt32(&maxInFlight)
			if cur <= prev || atomic.CompareAndSwapInt32(&maxInFlight, prev, cur) {
				break
			}
		}
		<-release
		atomic.AddInt32(&inFlight, -1)
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})
	rt := NewHostRoundTripper(base, limiter)

	var wg sync.WaitGroup
	var sent int32
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _ := http.NewRequest(http.MethodGet, "https://a.example.com/v2/tags", nil)
			if _, err := rt.RoundTrip(req); err == nil {
				atomic.AddInt32(&sent, 1)
			}
		}()
	}

	time.Sleep(80 * time.Millisecond)
	if got := atomic.LoadInt32(&maxInFlight); got > 2 {
		t.Fatalf("per-host concurrency cap exceeded: %d", got)
	}

	close(release)
	wg.Wait()
}

func TestImageHost(t *testing.T) {
	tests := map[string]string{
		"nginx":                              "docker.io",
		"jetstack/version-checker":           "docker.io",
		"docker.io/jetstack/version-checker": "docker.io",
		"quay.io/jetstack/version-checker":   "quay.io",
		"registry.example.com:5000/foo/bar":  "registry.example.com:5000",
	}
	for in, want := range tests {
		if got := ImageHost(in); got != want {
			t.Errorf("ImageHost(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestIsRateLimited(t *testing.T) {
	if IsRateLimited(nil) {
		t.Fatal("nil error must not be a rate limit")
	}
	if !IsRateLimited(errors.New("GET https://quay.io: 429 Too Many Requests")) {
		t.Fatal("expected 429 error string to be recognised")
	}
	if IsRateLimited(errors.New("connection refused")) {
		t.Fatal("unrelated error must not be a rate limit")
	}
	if !strings.Contains(ErrRateLimited.Error(), "rate limit") {
		t.Fatal("ErrRateLimited should describe a rate limit")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }
