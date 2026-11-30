package cache

import (
	"context"
	"sync"
)

// group deduplicates concurrent cache misses for the same index. Without it,
// many pods reconciling the same image at the same time would each issue their
// own upstream lookup, amplifying pressure on a (possibly rate limited)
// registry.
type group struct {
	mu    sync.Mutex
	calls map[string]*call
}

type call struct {
	key     string
	ctx     context.Context
	cancel  context.CancelFunc
	done    chan struct{}
	item    interface{}
	err     error
	waiters int
}

// do runs fetch once for all concurrent callers sharing the given key.
//
// The shared fetch runs on a context detached from any single caller, so one
// cancelled pod does not abort the lookup for every other pod waiting on it.
// Callers only receive a result while their own context is still alive.
//
// When every waiting caller has gone away the shared fetch is cancelled, so a
// cancelled lookup releases its resources (notably any per-host capacity held
// by the underlying registry request) instead of running to completion.
//
// A completed call is removed from the in-flight map automatically, so a later
// caller (for example after a failure) performs a fresh lookup.
func (g *group) do(ctx context.Context, key string, fetch func(context.Context) (interface{}, error)) (interface{}, error) {
	if err := ctx.Err(); err != nil {
		// The caller is already cancelled: do not start any work.
		return nil, err
	}

	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*call)
	}
	c, ok := g.calls[key]
	if !ok {
		sharedCtx, cancel := context.WithCancel(context.Background())
		c = &call{
			key:    key,
			ctx:    sharedCtx,
			cancel: cancel,
			done:   make(chan struct{}),
		}
		g.calls[key] = c
		go c.run(g, fetch)
	}
	c.waiters++
	g.mu.Unlock()

	select {
	case <-ctx.Done():
		g.mu.Lock()
		c.waiters--
		if c.waiters <= 0 {
			// Nobody is interested any more: release the shared lookup and
			// remove it so a later caller starts a fresh one rather than
			// joining an already cancelled fetch.
			if g.calls[c.key] == c {
				delete(g.calls, c.key)
			}
			c.cancel()
		}
		g.mu.Unlock()
		return nil, ctx.Err()
	case <-c.done:
		return c.item, c.err
	}
}

func (c *call) run(g *group, fetch func(context.Context) (interface{}, error)) {
	c.item, c.err = fetch(c.ctx)

	g.mu.Lock()
	if g.calls[c.key] == c {
		delete(g.calls, c.key)
	}
	g.mu.Unlock()

	c.cancel()
	close(c.done)
}

// inFlight reports the number of lookups currently being deduplicated. It
// exists for tests.
func (g *group) inFlight() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.calls)
}

// cancelAll cancels every in-flight lookup and forgets its state, releasing the
// resources (including per-host capacity) held by abandoned lookups. It is
// used when the owning cache shuts down.
func (g *group) cancelAll() {
	g.mu.Lock()
	calls := g.calls
	g.calls = nil
	g.mu.Unlock()

	for _, c := range calls {
		c.cancel()
	}
}
