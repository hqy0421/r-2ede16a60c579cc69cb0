package client

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/hashicorp/go-cleanhttp"
	"github.com/jetstack/version-checker/pkg/api"
	"github.com/jetstack/version-checker/pkg/client/acr"
	"github.com/jetstack/version-checker/pkg/client/docker"
	"github.com/jetstack/version-checker/pkg/client/ecr"
	"github.com/jetstack/version-checker/pkg/client/fallback"
	"github.com/jetstack/version-checker/pkg/client/gcr"
	"github.com/jetstack/version-checker/pkg/client/ghcr"
	"github.com/jetstack/version-checker/pkg/client/oci"
	"github.com/jetstack/version-checker/pkg/client/quay"
	"github.com/jetstack/version-checker/pkg/client/selfhosted"
	"github.com/jetstack/version-checker/pkg/client/util"
	"github.com/sirupsen/logrus"
)

// Used for testing/mocking purposes
type ClientHandler interface {
	Tags(ctx context.Context, imageURL string) ([]api.ImageTag, error)
}

// Client is a container image registry client to list tags of given image
// URLs.
type Client struct {
	fallbackClient api.ImageClient

	log     *logrus.Entry
	clients []api.ImageClient
}

// Options used to configure client authentication.
type Options struct {
	ACR        acr.Options
	Docker     docker.Options
	ECR        ecr.Options
	GCR        gcr.Options
	GHCR       ghcr.Options
	OCI        oci.Options
	Quay       quay.Options
	Selfhosted map[string]*selfhosted.Options

	Transport http.RoundTripper

	// HostLimiter bounds the requests sent to any single registry host and
	// honours upstream rate limit backoffs independently for every host.
	// A nil value uses defaults derived from the registry quotas.
	HostLimiter *util.HostLimiter

	// MaxConcurrentRequestsPerHost bounds simultaneous requests to a single
	// registry host when HostLimiter is nil.
	MaxConcurrentRequestsPerHost int
	// HostMaxWait bounds how long a lookup waits for per-host capacity when
	// HostLimiter is nil.
	HostMaxWait time.Duration
	// HostMaxBackoff caps the effective backoff applied to a host after an
	// upstream rate limit response when HostLimiter is nil.
	HostMaxBackoff time.Duration
}

func New(ctx context.Context, log *logrus.Entry, opts Options) (*Client, error) {
	log = log.WithField("component", "client")

	// A single limiter is shared by every client so that per-host state
	// (quotas, concurrency and backoff) is consistent across all of them. A
	// rate limited registry is isolated from every other registry.
	hostLimiter := opts.HostLimiter
	if hostLimiter == nil {
		hostOpts := util.DefaultHostLimiterOptions(log)
		if opts.MaxConcurrentRequestsPerHost > 0 {
			hostOpts.MaxConcurrent = opts.MaxConcurrentRequestsPerHost
		}
		if opts.HostMaxWait > 0 {
			hostOpts.MaxWait = opts.HostMaxWait
		}
		if opts.HostMaxBackoff > 0 {
			hostOpts.MaxBackoff = opts.HostMaxBackoff
		}
		hostLimiter = util.NewHostLimiter(hostOpts)
	}

	// Wrap the base transport once. Every configured client receives the same
	// transport, so requests are limited before they leave the process
	// regardless of which client issued them.
	baseTransport := opts.Transport
	if baseTransport == nil {
		baseTransport = cleanhttp.DefaultTransport()
	}
	limitedTransport := util.NewHostRoundTripper(baseTransport, hostLimiter)

	// Setup the transport for clients which support a configurable
	// RoundTripper. Every one receives the same per-host limited transport.
	opts.ACR.Transporter = limitedTransport
	opts.Quay.Transporter = limitedTransport
	opts.ECR.Transporter = limitedTransport
	opts.GHCR.Transporter = limitedTransport
	opts.GCR.Transporter = limitedTransport
	opts.OCI.Transporter = limitedTransport
	opts.Docker.Transporter = limitedTransport
	for _, sOpts := range opts.Selfhosted {
		if sOpts != nil {
			sOpts.Transporter = limitedTransport
		}
	}

	acrClient, err := acr.New(opts.ACR)
	if err != nil {
		return nil, fmt.Errorf("failed to create acr client: %w", err)
	}
	dockerClient, err := docker.New(opts.Docker, log)
	if err != nil {
		return nil, fmt.Errorf("failed to create docker client: %w", err)
	}

	var selfhostedClients []api.ImageClient
	for _, sOpts := range opts.Selfhosted {
		sClient, err := selfhosted.New(ctx, log, sOpts)
		if err != nil {
			return nil, fmt.Errorf("failed to create selfhosted client %q: %w",
				sOpts.Host, err)
		}

		selfhostedClients = append(selfhostedClients, sClient)
	}

	// Create some of the fallback clients
	ociclient, err := oci.New(&opts.OCI, log)
	if err != nil {
		return nil, fmt.Errorf("failed to create OCI client: %w", err)
	}
	anonSelfHosted, err := selfhosted.New(ctx, log, &selfhosted.Options{Transporter: limitedTransport})
	if err != nil {
		return nil, fmt.Errorf("failed to create anonymous Selfhosted client: %w", err)
	}
	annonDocker, err := docker.New(docker.Options{Transporter: limitedTransport}, log)
	if err != nil {
		return nil, fmt.Errorf("failed to create anonymous docker client: %w", err)
	}
	fallbackClient, err := fallback.New(ctx, log, []api.ImageClient{
		anonSelfHosted,
		annonDocker,
		ociclient,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create fallback client: %w", err)
	}

	c := &Client{
		// Append all the clients in order of which we want to check against
		clients: append(
			selfhostedClients,
			acrClient,
			ecr.New(opts.ECR),
			dockerClient,
			gcr.New(opts.GCR),
			ghcr.New(opts.GHCR),
			quay.New(opts.Quay, log),
		),
		fallbackClient: fallbackClient,
		log:            log,
	}

	for _, client := range append(c.clients, fallbackClient) {
		log.WithField("client", client.Name()).Debugf("registered client")
	}

	return c, nil
}

// Tags returns the full list of image tags available, for a given image URL.
func (c *Client) Tags(ctx context.Context, imageURL string) ([]api.ImageTag, error) {
	client, host, path := c.fromImageURL(imageURL)

	c.log.Debugf("using client %q for image URL %q", client.Name(), imageURL)
	repo, image := client.RepoImageFromPath(path)

	return client.Tags(ctx, host, repo, image)
}

// fromImageURL will return the appropriate registry client for a given
// image URL, and the host + path to search.
func (c *Client) fromImageURL(imageURL string) (api.ImageClient, string, string) {
	var host, path string

	if strings.Contains(imageURL, ".") || strings.Contains(imageURL, ":") {
		split := strings.SplitN(imageURL, "/", 2)
		if len(split) < 2 {
			path = imageURL
		} else {
			host, path = split[0], split[1]
		}
	} else {
		path = imageURL
	}

	for _, client := range c.clients {
		if client.IsHost(host) {
			return client, host, path
		}
	}

	// fall back to selfhosted with no path split
	return c.fallbackClient, host, path
}
