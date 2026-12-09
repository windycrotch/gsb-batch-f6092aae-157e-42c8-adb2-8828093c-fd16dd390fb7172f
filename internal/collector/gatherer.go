package collector

import (
	"fmt"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// versionedCollector exposes the cache state of a collector. The generation
// changes every time the collector refreshes or drops its cached metric set,
// and validUntil tells the gather cache how long the collector's own cached
// output stays authoritative. Together they let the gather cache reuse work
// without ever masking a TTL expiry or a failure.
type versionedCollector interface {
	cacheState() (generation uint64, validUntil time.Time)
}

// cachedGatherer wraps a prometheus.Gatherer and reuses the previously gathered
// metric families only while every collector's cache is still valid and no
// collector has refreshed its cache in the meantime.
//
// Gathering ~24k const metrics costs tens of milliseconds in hashing and DTO
// conversion, which would otherwise be paid on every scrape even when every
// collector serves a cached metric set. Reusing the gathered families makes
// cache-hit scrapes cheap while still guaranteeing that freshly collected data
// is never masked by old output, and that a TTL expiry always reaches Redis.
//
// Only collectors belonging to this gatherer are subject to the cache; wrap the
// sonic collectors in their own registry and compose with prometheus.Gatherers
// so unrelated metrics (Go runtime, process) keep being gathered every scrape.
type cachedGatherer struct {
	underlying prometheus.Gatherer
	collectors []prometheus.Collector

	mu          sync.Mutex
	families    []*dto.MetricFamily
	generations []uint64
	cacheValid  bool
	inflight    *gatherCall
}

type gatherCall struct {
	done     chan struct{}
	families []*dto.MetricFamily
	err      error
}

func NewCachedGatherer(underlying prometheus.Gatherer, collectors []prometheus.Collector) prometheus.Gatherer {
	return &cachedGatherer{
		underlying: underlying,
		collectors: collectors,
	}
}

// cacheState returns the combined generation and the earliest cache expiry of
// all collectors. The expiry reflects the collectors' state at call time; it
// is only used for pre-gather decisions, so a call made while holding g.mu
// must be careful: cacheState locks each collector, and collectors never take
// g.mu, so there is no lock cycle.
//
// A collector without a versioned cache forces a regather.
func (g *cachedGatherer) cacheState() ([]uint64, time.Time) {
	generations := make([]uint64, 0, len(g.collectors))
	validUntil := time.Time{}

	for _, collector := range g.collectors {
		versioned, ok := collector.(versionedCollector)
		if !ok {
			generations = append(generations, 1<<63)
			return generations, time.Time{}
		}

		generation, until := versioned.cacheState()
		generations = append(generations, generation)

		if until.IsZero() {
			return generations, time.Time{}
		}
		if validUntil.IsZero() || until.Before(validUntil) {
			validUntil = until
		}
	}

	return generations, validUntil
}

func generationsEqual(left, right []uint64) bool {
	if len(left) != len(right) {
		return false
	}

	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}

	return true
}

func (g *cachedGatherer) Gather() ([]*dto.MetricFamily, error) {
	// Sample the state before gathering. This is the lookup key: if a collector
	// refreshed since the last gather, the generations differ and the cached
	// output is stale, so it is rebuilt.
	generations, validUntil := g.cacheState()

	g.mu.Lock()
	if g.cacheValid && !validUntil.IsZero() && time.Now().Before(validUntil) && generationsEqual(g.generations, generations) {
		families := g.families
		g.mu.Unlock()

		return families, nil
	}

	// Concurrent scrapes that land on an expired cache share one gather instead
	// of each rebuilding ~24k metrics.
	if call := g.inflight; call != nil {
		g.mu.Unlock()
		<-call.done

		return call.families, call.err
	}

	call := &gatherCall{done: make(chan struct{})}
	g.inflight = call
	g.mu.Unlock()

	var (
		families []*dto.MetricFamily
		err      error
	)

	// Store the state observed *after* gathering. A gather refreshes the
	// collectors and moves their generations, so the pre-gather state would
	// never match again and the cache would never be reused. The post-gather
	// state belongs to the output just gathered, so cache hits are served
	// exactly until some collector refreshes again or its TTL expires.
	func() {
		// Publish and release waiters from a deferred block: if the underlying
		// gather panics, waiters must not stay blocked on call.done forever.
		defer func() {
			if recovered := recover(); recovered != nil {
				families, err = nil, fmt.Errorf("metric gathering panicked: %v", recovered)
			}

			g.mu.Lock()
			if err == nil {
				g.families = families
				g.generations, _ = g.cacheState()
				g.cacheValid = true
			}
			g.inflight = nil
			call.families, call.err = families, err
			g.mu.Unlock()

			close(call.done)
		}()

		families, err = g.underlying.Gather()
	}()

	return families, err
}
