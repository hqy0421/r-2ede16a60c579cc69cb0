# Registry Rate Limiting

version-checker queries several container registries. Registries enforce their
own quotas and may briefly reject requests with a `429 Too Many Requests` (or
`503 Service Unavailable`) response. The following behaviour keeps lookups
within each registry's real quota without letting one slow registry stall the
rest of the checks.

### Per-host isolation

Every registry host has its own independent limiter state:

- **Concurrency cap** — at most `--max-concurrent-requests-per-host` requests
  are in flight against a single host at any time (default `8`). A saturated
  host cannot starve another host's lookups.
- **Effective backoff** — when a host rejects a request, the `Retry-After`
  header (or an exponential backoff, if absent) sets a cooldown for that host
  only. Lookups are not sent to that host during the cooldown, so the
  controller does not amplify the pressure. Lookups to every other host
  continue normally and never inherit the delay.
- **Bounded waiting** — a lookup waits at most
  `--max-rate-limit-wait-per-host` (default `5s`) for a host, whether for a
  cooldown to elapse or for a concurrency slot to free up. If the wait would be
  longer, the lookup is rejected locally and retried on the normal reconcile
  schedule, so a rate limited registry cannot hold workers hostage.
- **Bounded backoff** — `--max-rate-limit-backoff-per-host` (default `10m`)
  caps the effective cooldown applied to a host.
- **Resumption** — once the cooldown elapses, traffic resumes automatically in
  a bounded way, limited by the per-host concurrency cap. A rejected lookup is
  never retried in a tight loop while the host is still backing off.

### Lookup deduplication

Concurrent lookups for the same image are deduplicated: when many pods are
reconciled at the same time, only one upstream lookup is issued and the result
is shared. Once the result is cached (keyed by the image and its options),
later pods are served from the cache without contacting the registry. Rejected
lookups and cache hits are therefore never counted as new upstream lookups and
never add pressure to a registry.

If every caller waiting on a shared lookup is cancelled, the shared lookup is
cancelled too, releasing the per-host capacity it holds.

### Configuration reference

| Flag | Default | Description |
| --- | --- | --- |
| `--max-concurrent-requests-per-host` | `8` | Maximum simultaneous requests to a single registry host. |
| `--max-rate-limit-wait-per-host` | `5s` | Maximum time a lookup may wait for a single host before being rejected and retried later. |
| `--max-rate-limit-backoff-per-host` | `10m` | Maximum effective backoff applied to a host after an upstream rate limit response. |

# Kubernetes Version Monitoring
version-checker now includes built-in Kubernetes cluster version monitoring capabilities. This feature automatically compares your cluster's current Kubernetes version against the latest available versions from official Kubernetes release channels.

### How It Works

The Kubernetes version checker:
- Fetches the current cluster version using the Kubernetes Discovery API
- Compares it against the latest version from the configured Kubernetes release channel (using official `https://dl.k8s.io/release/` endpoints)
- Exposes the comparison as Prometheus metrics for monitoring and alerting
- Strips metadata from versions for accurate semantic version comparison (e.g., `v1.28.2-gke.1` becomes `v1.28.2`)

### Configuration

You can configure the Kubernetes version checking behavior using the following CLI flags:

- `--kube-channel`: Specifies which Kubernetes release channel to check against (default: `"stable"`)
  - Examples: `stable`, `latest`, `stable-1.28`, `latest-1.29`
- `--kube-interval`: How often to check for Kubernetes version updates (default: same as `--cache-sync-period`, 5 hours)

### Metrics

The Kubernetes version monitoring exposes the following Prometheus metric:

```
version_checker_is_latest_kube_version{current_version="1.28.2", latest_version="1.29.1", channel="stable"} 0
```

- Value `1`: Cluster is running the latest version from the specified channel
- Value `0`: Cluster is not running the latest version (update available)

### Supported Channels

version-checker uses official Kubernetes release channels:

- `stable` - Latest stable Kubernetes release (recommended)
- `latest` - Latest Kubernetes release (including pre-releases)
- `latest-1.28` - Latest patch for Kubernetes 1.28.x
- `latest-1.27` - Latest patch for Kubernetes 1.27.x

### Examples

```bash
# Check against latest stable Kubernetes
version-checker --kube-version-channel=stable

# Check against latest Kubernetes (including alpha/beta)
version-checker --kube-version-channel=latest

# Check against latest 1.28.x patch
version-checker --kube-version-channel=latest-1.28

# Monitor against a specific version channel with custom interval
./version-checker --kube-channel=stable-1.28 --kube-interval=1h
```

### Managed Kubernetes Support

Works with all managed Kubernetes services:
- **Amazon EKS**: Compares `v1.28.2-eks-abc123` against upstream `v1.28.2`
- **Google GKE**: Compares `v1.28.2-gke.1034000` against upstream `v1.28.2`  
- **Azure AKS**: Compares `v1.28.2-aks-xyz789` against upstream `v1.28.2`