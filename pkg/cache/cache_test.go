package cache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/jetstack/version-checker/pkg/api"
)

type fetchHandler struct {
	calls  int32
	block  chan struct{}
	result interface{}
	err    error
}

func (h *fetchHandler) Fetch(ctx context.Context, _ string, _ *api.Options) (interface{}, error) {
	atomic.AddInt32(&h.calls, 1)
	if h.block != nil {
		select {
		case <-h.block:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return h.result, h.err
}

func testLog() *logrus.Entry {
	return logrus.NewEntry(logrus.New())
}

func TestCacheDeduplicatesConcurrentMisses(t *testing.T) {
	handler := &fetchHandler{block: make(chan struct{}), result: "value"}
	c := New(testLog(), time.Minute, handler)

	const callers = 10
	var wg sync.WaitGroup
	results := make([]interface{}, callers)
	errs := make([]error, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], errs[i] = c.Get(context.Background(), "index", "fetch", nil)
		}(i)
	}

	// Wait for the single shared fetch to start, then release it.
	waitFor(t, func() bool { return atomic.LoadInt32(&handler.calls) == 1 })
	close(handler.block)
	wg.Wait()

	if got := atomic.LoadInt32(&handler.calls); got != 1 {
		t.Fatalf("expected a single upstream fetch, got %d", got)
	}
	for i := 0; i < callers; i++ {
		if errs[i] != nil {
			t.Fatalf("caller %d got error: %v", i, errs[i])
		}
		if results[i] != "value" {
			t.Fatalf("caller %d got %v", i, results[i])
		}
	}

	// Once cached, later callers are served without another fetch.
	if _, err := c.Get(context.Background(), "index", "fetch", nil); err != nil {
		t.Fatal(err)
	}
	if got := atomic.LoadInt32(&handler.calls); got != 1 {
		t.Fatalf("cache hit caused a fetch (calls=%d)", got)
	}
}

func TestCacheFailedFetchIsRetried(t *testing.T) {
	handler := &fetchHandler{err: errors.New("upstream unavailable")}
	c := New(testLog(), time.Minute, handler)

	if _, err := c.Get(context.Background(), "index", "fetch", nil); err == nil {
		t.Fatal("expected error")
	}
	// A failure must not be cached or leave dedupe state behind.
	handler.err = nil
	handler.result = "value"
	item, err := c.Get(context.Background(), "index", "fetch", nil)
	if err != nil {
		t.Fatalf("expected retry to succeed, got %v", err)
	}
	if item != "value" {
		t.Fatalf("unexpected item: %v", item)
	}
	if got := atomic.LoadInt32(&handler.calls); got != 2 {
		t.Fatalf("expected failed lookup to be retried, calls=%d", got)
	}
}

func TestCacheCancelledCallerDoesNotAbortSharedFetch(t *testing.T) {
	handler := &fetchHandler{block: make(chan struct{}), result: "value"}
	c := New(testLog(), time.Minute, handler)

	// A caller that is cancelled must not abort the shared fetch.
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Get(cancelledCtx, "index", "fetch", nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if got := atomic.LoadInt32(&handler.calls); got != 0 {
		t.Fatal("cancelled caller should not start a fetch")
	}

	liveCh := make(chan error, 1)
	go func() {
		_, err := c.Get(context.Background(), "index", "fetch", nil)
		liveCh <- err
	}()
	waitFor(t, func() bool { return atomic.LoadInt32(&handler.calls) == 1 })
	close(handler.block)

	select {
	case err := <-liveCh:
		if err != nil {
			t.Fatalf("live caller failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("live caller did not complete")
	}
}

func TestCacheAllCallersCancelledReleasesFetch(t *testing.T) {
	release := make(chan struct{})
	handler := &cancelledHandler{release: release}
	c := New(testLog(), time.Minute, handler)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, err := c.Get(ctx, "index", "fetch", nil)
		errCh <- err
	}()

	waitFor(t, func() bool { return atomic.LoadInt32(&handler.started) == 1 })
	// The shared fetch must observe cancellation once every caller has gone.
	cancel()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("caller did not return after cancellation")
	}

	select {
	case <-handler.observedCancel:
	case <-time.After(time.Second):
		t.Fatal("shared fetch was not cancelled after all callers left")
	}
}

type cancelledHandler struct {
	started        int32
	release        chan struct{}
	observedCancel chan struct{}
	once           sync.Once
}

func (h *cancelledHandler) Fetch(ctx context.Context, _ string, _ *api.Options) (interface{}, error) {
	if h.observedCancel == nil {
		h.observedCancel = make(chan struct{})
	}
	atomic.StoreInt32(&h.started, 1)
	select {
	case <-h.release:
		return "value", nil
	case <-ctx.Done():
		h.once.Do(func() { close(h.observedCancel) })
		return nil, ctx.Err()
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition not met in time")
}
