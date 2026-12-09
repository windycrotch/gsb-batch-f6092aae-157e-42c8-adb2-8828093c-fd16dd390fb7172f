package main

import (
	"context"
	"sync"
	"time"

	"github.com/mailgun/mailgun-go/v5/mtypes"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog/log"
)

// Default collection tuning. The concurrency default is at least the modeled
// domain budget (20) so a scrape with 20 domains and 200ms upstream latency
// completes in roughly one upstream round (~200ms plus overhead).
const (
	defaultConcurrency  = 64
	defaultCallTimeout  = 2 * time.Second
	defaultScrapeBudget = 10 * time.Second
	defaultBackoffBase  = 50 * time.Millisecond
	defaultBackoffMax   = time.Second
)

// scrapeOutcome is the three-valued health state encoded in the unlabeled
// mailgun_up gauge so dashboards can distinguish the three situations that
// the old binary gauge collapsed into "1":
//
//	outcomeAllSucceeded  -> 1   every domain (and the domain-list call) OK
//	outcomePartial       -> 0.5 some domains OK and some failed/skipped
//	outcomeAllFailed     -> 0   domain list failed or every domain failed
type scrapeOutcome int

const (
	outcomeAllFailed scrapeOutcome = iota
	outcomePartial
	outcomeAllSucceeded
)

func (o scrapeOutcome) gaugeValue() float64 {
	switch o {
	case outcomeAllSucceeded:
		return 1
	case outcomePartial:
		return 0.5
	default:
		return 0
	}
}

// domainResult is the isolated outcome of fetching one domain's metrics.
// A non-nil err means this domain contributes no stats metrics; its state
// metric is still emitted.
type domainResult struct {
	info    mtypes.Domain
	metrics *mtypes.Metrics
	err     error
}

// scrapeResult is the shared, immutable output of one upstream scrape. Every
// Collect call that joined the same single-flight group emits this same
// result instead of triggering another upstream round.
type scrapeResult struct {
	domainResults []domainResult
	domainsErr    error
	outcome       scrapeOutcome
	duration      time.Duration
}

// scrapeFlight is the single-flight gate state for one in-progress scrape.
type scrapeFlight struct {
	done   chan struct{}
	result *scrapeResult
	joins  int // number of Collect calls (including the leader) attached
}

// ExporterOption customizes an Exporter created with NewExporterWithClient.
// It is primarily intended for tests and operational tuning.
type ExporterOption func(*Exporter)

// WithConcurrency bounds the number of domain metrics requests running in
// parallel within one scrape.
func WithConcurrency(n int) ExporterOption {
	return func(e *Exporter) {
		if n > 0 {
			e.concurrency = n
		}
	}
}

// WithCallTimeout sets the per-upstream-call timeout.
func WithCallTimeout(d time.Duration) ExporterOption {
	return func(e *Exporter) {
		if d > 0 {
			e.callTimeout = d
		}
	}
}

// WithScrapeBudget sets the overall deadline for one scrape (domain list plus
// all domain requests).
func WithScrapeBudget(d time.Duration) ExporterOption {
	return func(e *Exporter) {
		if d > 0 {
			e.scrapeBudget = d
		}
	}
}

// WithBackoff overrides the exponential backoff base and ceiling.
func WithBackoff(base, max time.Duration) ExporterOption {
	return func(e *Exporter) {
		e.backoffs = newBackoffTracker(base, max, e.backoffs.clock)
	}
}

// WithClock injects a controllable clock into the backoff tracker (tests).
func WithClock(c Clock) ExporterOption {
	return func(e *Exporter) {
		e.backoffs = newBackoffTracker(e.backoffs.base, e.backoffs.max, c)
	}
}

// Collect implements prometheus.Collector.
//
// At most one scrape contacts the upstream at any moment. Concurrent Collect
// calls (for example overlapping /metrics requests) attach to the in-flight
// scrape, wait for it to finish and emit its result — the upstream is never
// called once per HTTP request. A Collect that starts after a scrape finished
// begins the next scrape round, so sequential Prometheus scrapes always fetch
// fresh data.
func (e *Exporter) Collect(ch chan<- prometheus.Metric) {
	flight := e.joinFlight()

	<-flight.done

	e.flightMu.Lock()
	result := flight.result
	e.flightMu.Unlock()

	if result == nil {
		// The exporter was closed before any scrape completed; report down
		// explicitly instead of emitting nothing.
		ch <- prometheus.MustNewConstMetric(e.up, prometheus.GaugeValue, 0)
		return
	}

	e.emitMetrics(ch, result)
}

// joinFlight returns the active flight for a concurrent Collect to wait on,
// or starts a new leader scrape in a tracked goroutine. All state transitions
// happen under flightMu; the lock is never held while waiting on upstream I/O.
func (e *Exporter) joinFlight() *scrapeFlight {
	e.flightMu.Lock()
	defer e.flightMu.Unlock()

	select {
	case <-e.closed:
		return e.closedFlight
	default:
	}

	if e.flight != nil {
		e.flight.joins++
		return e.flight
	}

	flight := &scrapeFlight{done: make(chan struct{}), joins: 1}
	e.flight = flight
	e.wg.Add(1)
	go e.runScrape(flight)
	return flight
}

// flightJoinCount reports how many Collect calls are attached to the current
// flight (0 when no scrape is running). Used by tests to synchronize
// coalescing assertions.
func (e *Exporter) flightJoinCount() int {
	e.flightMu.Lock()
	defer e.flightMu.Unlock()
	if e.flight == nil {
		return 0
	}
	return e.flight.joins
}

// Close cancels the root context, which aborts all in-flight upstream calls
// (the production Mailgun HTTP client and well-behaved test doubles honor the
// context), and waits for every leader scrape goroutine to release its
// resources. It is safe to call concurrently and multiple times.
func (e *Exporter) Close() {
	e.closeOnce.Do(func() { close(e.closed) })

	e.flightMu.Lock()
	e.rootCancel()
	e.flightMu.Unlock()

	e.wg.Wait()
}

// runScrape executes one upstream scrape and publishes the shared result.
func (e *Exporter) runScrape(flight *scrapeFlight) {
	defer e.wg.Done()

	result := e.executeScrape()

	flight.result = result

	e.flightMu.Lock()
	if e.flight == flight {
		e.flight = nil
	}
	e.flightMu.Unlock()

	close(flight.done)
}

// executeScrape runs the domain-list call and the concurrent per-domain
// metrics calls. Domain failures are isolated: they are recorded on the
// result and never abort the other domains.
func (e *Exporter) executeScrape() *scrapeResult {
	start := time.Now()
	result := &scrapeResult{}

	ctx, cancel := context.WithTimeout(e.rootCtx, e.scrapeBudget)
	defer cancel()

	// 1. Domain list, guarded by its own backoff target.
	var domains []mtypes.Domain
	if e.backoffs.allow(domainsBackoffKey) {
		callCtx, callCancel := context.WithTimeout(ctx, e.callTimeout)
		listed, err := e.mg.GetDomains(callCtx)
		callCancel()

		if err != nil {
			log.Error().Err(err).Msg("Scrape of Mailgun's API failed while fetching domains")
			if e.rootCtx.Err() == nil {
				e.backoffs.recordFailure(domainsBackoffKey)
			}
			result.domainsErr = err
		} else {
			e.backoffs.recordSuccess(domainsBackoffKey)
			domains = listed
		}
	} else {
		log.Warn().Msg("Skipping domain-list request: backoff window open after repeated upstream failures")
		result.domainsErr = errDomainsBackedOff
	}

	// 2. Per-domain metrics, concurrently with bounded parallelism.
	if result.domainsErr == nil {
		result.domainResults = e.fetchDomainsConcurrent(ctx, domains)
	}

	result.outcome = classifyOutcome(result)
	result.duration = time.Since(start)

	log.Debug().
		Int("domains", len(domains)).
		Int("results", len(result.domainResults)).
		Str("outcome", result.outcome.String()).
		Dur("duration", result.duration).
		Msg("Mailgun scrape completed")

	return result
}

// fetchDomainsConcurrent fans out one goroutine per domain with a bounded
// semaphore and writes each result into its original index, preserving the
// domain-list order for deterministic metric output.
func (e *Exporter) fetchDomainsConcurrent(parent context.Context, domains []mtypes.Domain) []domainResult {
	results := make([]domainResult, len(domains))
	sem := make(chan struct{}, e.concurrency)
	var wg sync.WaitGroup

	for i, info := range domains {
		select {
		case sem <- struct{}{}:
		case <-parent.Done():
			results[i] = domainResult{info: info, err: parent.Err()}
			continue
		}

		wg.Add(1)
		go func(i int, info mtypes.Domain) {
			defer wg.Done()
			defer func() { <-sem }()
			results[i] = e.fetchDomainMetrics(parent, info)
		}(i, info)
	}

	wg.Wait()
	return results
}

// fetchDomainMetrics collects a single domain, honoring that domain's
// backoff state. A failure is returned as an isolated domainResult; it never
// panics and never affects sibling domains.
func (e *Exporter) fetchDomainMetrics(parent context.Context, info mtypes.Domain) domainResult {
	domain := info.Name

	if !e.backoffs.allow(domain) {
		log.Warn().Str("domain", domain).
			Msg("Skipping domain metrics request: backoff window open after repeated upstream failures")
		return domainResult{info: info, err: errDomainBackedOff}
	}

	callCtx, cancel := context.WithTimeout(parent, e.callTimeout)
	defer cancel()

	metrics, err := e.mg.GetMetrics(callCtx, domain)
	if err != nil {
		log.Error().Err(err).Str("domain", domain).Msg("Failed to get metrics for domain")
		if e.rootCtx.Err() == nil {
			e.backoffs.recordFailure(domain)
		}
		return domainResult{info: info, err: err}
	}

	e.backoffs.recordSuccess(domain)

	if metrics == nil {
		metrics = &mtypes.Metrics{}
	}
	if metrics.AcceptedIncomingCount == nil && metrics.AcceptedOutgoingCount == nil {
		log.Warn().Str("domain", domain).
			Msg("Metrics API returned no data; check that your Mailgun plan includes the analytics API, or verify that there was mail activity in the last 4h.")
	}

	return domainResult{info: info, metrics: metrics}
}

// classifyOutcome derives the three-valued overall availability state.
func classifyOutcome(r *scrapeResult) scrapeOutcome {
	if r.domainsErr != nil {
		return outcomeAllFailed
	}
	if len(r.domainResults) == 0 {
		// The domain list call succeeded but the account has no domains;
		// there is nothing to fail and the legacy exporter reported up=1.
		return outcomeAllSucceeded
	}

	succeeded := 0
	for _, d := range r.domainResults {
		if d.err == nil {
			succeeded++
		}
	}

	switch {
	case succeeded == len(r.domainResults):
		return outcomeAllSucceeded
	case succeeded == 0:
		return outcomeAllFailed
	default:
		return outcomePartial
	}
}

// String returns the human-readable outcome name used in logs.
func (o scrapeOutcome) String() string {
	switch o {
	case outcomeAllSucceeded:
		return "all_succeeded"
	case outcomePartial:
		return "partial"
	default:
		return "all_failed"
	}
}

// emitMetrics renders a shared scrapeResult as Prometheus metrics. The metric
// set and labels are unchanged from the original exporter so existing
// dashboards and tests keep working; only the value of mailgun_up gains the
// partial-failure state (0.5).
func (e *Exporter) emitMetrics(ch chan<- prometheus.Metric, r *scrapeResult) {
	for _, d := range r.domainResults {
		domain := d.info.Name

		state := 1
		if d.info.State != "active" {
			state = 0
		}
		ch <- prometheus.MustNewConstMetric(e.state, prometheus.GaugeValue, float64(state), domain)

		if d.err != nil {
			// Failed/backed-off domain: no stats series for this round.
			continue
		}

		metrics := d.metrics
		getVal := func(p *uint64) float64 {
			if p == nil {
				return 0
			}
			return float64(*p)
		}

		ch <- prometheus.MustNewConstMetric(e.accepted, prometheus.GaugeValue, getVal(metrics.AcceptedIncomingCount), domain, "incoming")
		ch <- prometheus.MustNewConstMetric(e.accepted, prometheus.GaugeValue, getVal(metrics.AcceptedOutgoingCount), domain, "outgoing")

		ch <- prometheus.MustNewConstMetric(e.clicked, prometheus.GaugeValue, getVal(metrics.ClickedCount), domain)
		ch <- prometheus.MustNewConstMetric(e.complained, prometheus.GaugeValue, getVal(metrics.ComplainedCount), domain)

		ch <- prometheus.MustNewConstMetric(e.delivered, prometheus.GaugeValue, getVal(metrics.DeliveredHTTPCount), domain, "http")
		ch <- prometheus.MustNewConstMetric(e.delivered, prometheus.GaugeValue, getVal(metrics.DeliveredSMTPCount), domain, "smtp")

		ch <- prometheus.MustNewConstMetric(e.failedPermanent, prometheus.GaugeValue, getVal(metrics.HardBouncesCount), domain, "bounce")
		ch <- prometheus.MustNewConstMetric(e.failedPermanent, prometheus.GaugeValue, getVal(metrics.DelayedBounceCount), domain, "delayed_bounce")
		ch <- prometheus.MustNewConstMetric(e.failedPermanent, prometheus.GaugeValue, getVal(metrics.SuppressedBouncesCount), domain, "suppress_bounce")
		ch <- prometheus.MustNewConstMetric(e.failedPermanent, prometheus.GaugeValue, getVal(metrics.SuppressedComplaintsCount), domain, "suppress_complaint")
		ch <- prometheus.MustNewConstMetric(e.failedPermanent, prometheus.GaugeValue, getVal(metrics.SuppressedUnsubscribedCount), domain, "suppress_unsubscribe")
		ch <- prometheus.MustNewConstMetric(e.failedPermanent, prometheus.GaugeValue, getVal(metrics.SoftBouncesCount), domain, "soft_bounce")

		ch <- prometheus.MustNewConstMetric(e.failedTemporary, prometheus.GaugeValue, getVal(metrics.TemporaryFailedESPBlockCount), domain, "esp_block")

		ch <- prometheus.MustNewConstMetric(e.opened, prometheus.GaugeValue, getVal(metrics.OpenedCount), domain)
		ch <- prometheus.MustNewConstMetric(e.stored, prometheus.GaugeValue, getVal(metrics.StoredCount), domain)
		ch <- prometheus.MustNewConstMetric(e.unsubscribed, prometheus.GaugeValue, getVal(metrics.UnsubscribedCount), domain)
	}

	ch <- prometheus.MustNewConstMetric(e.up, prometheus.GaugeValue, r.outcome.gaugeValue())
}
