# prometheus-mailgun-exporter
Prometheus Mailgun Exporter

## Build
`make` will build both binary and Docker image

## Run
The exporter will serve metrics on `http://<ip>:9616/metrics`, and a healthz endpoint on `http://<ip>:9616/healthz` for use in Kubernetes

`export MG_API_KEY=<api_key>`

* Docker
  1. `docker run -ti --rm --name prometheus-mailgun-exporter -e MG_API_KEY -p 9616:9616 missionlane/prometheus-mailgun-exporter:latest`
* Binary
  1. `./prometheus-mailgun-exporter`

## Collection behavior

Each scrape of `/metrics`:

1. Fetches the domain list once.
2. Fetches every domain's metrics **concurrently** (bounded worker pool), so
   scrape time stays close to the slowest single upstream call instead of the
   sum over domains. With 20 domains at 200ms upstream latency a scrape is
   well under the 600ms P95 budget.
3. Isolates failures per domain: a failing or slow domain only omits its own
   stats series; all other domains are still exported. The domain's
   `mailgun_domain_state` is always emitted.
4. Coalesces overlapping scrapes: while one scrape is in flight, concurrent
   `/metrics` requests wait for and reuse its result. The upstream is never
   called once per HTTP request, so a burst of scrapes cannot multiply
   upstream calls.
5. Applies per-target exponential backoff (domain-list endpoint and each
   domain independently) after sustained failures. During a backoff window
   requests are skipped locally without touching the upstream; after the
   window elapses a single half-open trial is allowed, and a successful trial
   resets the state. A recovered upstream is therefore picked up by the next
   scrape rather than staying failed forever.
6. Cancels all in-flight upstream calls on process shutdown (SIGINT/SIGTERM)
   and drains the HTTP server within a 5s grace period.

The unlabeled `mailgun_up` gauge carries the overall availability state:

| Value | Meaning |
|-------|---------|
| `1`   | Domain list and every domain metrics call succeeded |
| `0.5` | At least one domain succeeded and at least one failed/was backed off |
| `0`   | Domain list failed, or every domain failed/was skipped |

All per-domain metric names and labels are unchanged.

## Configuration

| Variable | Description | Default |
|----------|-------------|---------|
| `MG_API_KEY` | Mailgun API key (required) | |
| `API_BASE` | Mailgun API base URL | `https://api.mailgun.net` |
| `MG_SCRAPE_CONCURRENCY` | Maximum concurrent per-domain metrics requests | `64` |
| `MG_UPSTREAM_TIMEOUT` | Timeout for a single upstream call (Go duration) | `2s` |
| `MG_SCRAPE_BUDGET` | Overall deadline for one scrape (Go duration) | `10s` |
| `MG_BACKOFF_BASE` | Initial exponential backoff window (Go duration) | `50ms` |
| `MG_BACKOFF_MAX` | Maximum backoff window (Go duration, must be `>= MG_BACKOFF_BASE`) | `1s` |

The listen address and metrics path keep the original flags:
`--web.listen-address` (default `:9616`) and `--web.telemetry-path`
(default `/metrics`).

## Europe Users

`export API_BASE=https://api.eu.mailgun.net`

## Dashboard
A Grafana dashboard is included in [grafana/dashboard.json](grafana/dashboard.json).
The "API State" panel graphs `mailgun_up` directly, so the `0.5` level makes
partial-failure rounds visible alongside full success (`1`) and full failure
(`0`).

## Tests

```sh
go test ./...                      # unit + acceptance tests
go test ./... -run TestExporter_Collect -count=5
go test . -bench BenchmarkCollect -benchtime=20x -count=3
```

The `BenchmarkCollect` pattern also matches the repository's own
`BenchmarkCollectScrapeBudget20`, which models 20 domains at a 200ms
upstream delay.

The acceptance suite (`scrape_acceptance_test.go`) exercises the A1–A8 budgets:
full/partial/all-failed availability values, concurrent single-flight
coalescing, the 20-domain/200ms P95 latency budget, 50-round call counts,
backoff recovery through the real Mailgun adapter and HTTP entry, shutdown
cancellation within 5s, and bounded heap growth.
