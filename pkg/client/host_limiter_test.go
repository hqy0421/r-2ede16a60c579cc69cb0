package client

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jetstack/version-checker/pkg/api"
	"github.com/jetstack/version-checker/pkg/client/selfhosted"
	"github.com/jetstack/version-checker/pkg/client/util"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func testLog() *logrus.Entry { return logrus.NewEntry(logrus.New()) }

// newLimitingClient wires a Client the way New does but with a transport that
// counts and answers requests, so the per-host limiter can be observed through
// the real Tags path.
func newLimitingClient(t *testing.T, limiter *util.HostLimiter, base roundTripFunc) *Client {
	t.Helper()

	limited := util.NewHostRoundTripper(base, limiter)
	selfhostedClient, err := selfhosted.New(context.Background(), testLog(), &selfhosted.Options{
		Host:        "https://example.com",
		Transporter: limited,
	})
	require.NoError(t, err)

	return &Client{
		clients: []api.ImageClient{selfhostedClient},
		log:     testLog(),
	}
}

func TestTagsPerHostBackoffIsolation(t *testing.T) {
	var hostACalls, hostBCalls int32

	limiter := util.NewHostLimiter(util.HostLimiterOptions{
		MinBackoff: time.Hour,
		MaxBackoff: time.Hour,
		MaxWait:    time.Minute,
	})
	// Simulate an upstream rate limit on host A only.
	limiter.RecordRateLimit("a.example.com")

	base := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Hostname() {
		case "a.example.com":
			atomic.AddInt32(&hostACalls, 1)
			return &http.Response{StatusCode: http.StatusTooManyRequests, Body: http.NoBody}, nil
		case "b.example.com":
			atomic.AddInt32(&hostBCalls, 1)
			return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody}, nil
		}
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})

	c := newLimitingClient(t, limiter, base)

	// Host A is backing off, so the request is rejected without being sent.
	_, err := c.Tags(context.Background(), "a.example.com/repo/image")
	require.Error(t, err)
	// The rejection must remain visible in the error chain so the controller
	// can distinguish a deferred lookup from a genuine failure.
	assert.True(t, errors.Is(err, util.ErrRateLimited), "expected error chain to contain ErrRateLimited, got %v", err)
	assert.Equal(t, int32(0), atomic.LoadInt32(&hostACalls), "host A must not receive a request during backoff")

	// Host B is unaffected and continues to be checked.
	_, err = c.Tags(context.Background(), "b.example.com/repo/image")
	require.Error(t, err) // 404 from the fake upstream
	assert.Equal(t, int32(1), atomic.LoadInt32(&hostBCalls), "host B should be queried")
}
