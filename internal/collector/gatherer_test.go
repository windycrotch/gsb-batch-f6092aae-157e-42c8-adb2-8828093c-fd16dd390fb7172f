package collector

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

type countingGatherer struct {
	calls    int32
	delay    time.Duration
	delegate prometheus.Gatherer
	families []*dto.MetricFamily
}

func (c *countingGatherer) Gather() ([]*dto.MetricFamily, error) {
	atomic.AddInt32(&c.calls, 1)
	if c.delay > 0 {
		time.Sleep(c.delay)
	}

	if c.delegate != nil {
		return c.delegate.Gather()
	}

	return c.families, nil
}

func newCountingGatherer(delegate prometheus.Gatherer) *countingGatherer {
	name := "test_gather_metric"
	return &countingGatherer{
		delegate: delegate,
		families: []*dto.MetricFamily{{
			Name: &name,
			Type: func() *dto.MetricType { t := dto.MetricType_GAUGE; return &t }(),
			Metric: []*dto.Metric{{
				Gauge: &dto.Gauge{Value: func() *float64 { v := 1.0; return &v }()},
			}},
		}},
	}
}

// TestCachedGathererRegathersAfterCollectorFailure ensures a failed collector
// invalidates the gather cache even though other collectors are still cached.
func TestCachedGathererRegathersAfterCollectorFailure(t *testing.T) {
	reader := newFakeReader()
	buildScaleData(reader, 11)

	restore := setRedisProvider(reader)
	defer restore()

	logger := testLogger()
	registry := prometheus.NewRegistry()
	collectors := []prometheus.Collector{
		NewInterfaceCollector(logger),
		NewHwCollector(logger),
		NewCrmCollector(logger),
		NewQueueCollector(logger),
	}
	for _, collector := range collectors {
		if err := registry.Register(collector); err != nil {
			t.Fatalf("register failed: %v", err)
		}
	}

	underlying := newCountingGatherer(registry)
	gatherer := NewCachedGatherer(underlying, collectors)

	if _, err := gatherer.Gather(); err != nil {
		t.Fatalf("first gather failed: %v", err)
	}
	warmCalls := atomic.LoadInt32(&underlying.calls)

	// Every collector now has a warm cache: scrapes must keep being served from
	// the gather cache without gathering again.
	for i := 0; i < 3; i++ {
		if _, err := gatherer.Gather(); err != nil {
			t.Fatalf("cached gather failed: %v", err)
		}
	}
	if atomic.LoadInt32(&underlying.calls) != warmCalls {
		t.Fatal("gather cache did not reuse output while all collector caches were valid")
	}

	// Fail one collector and expire its cache: the gather cache must rebuild.
	reader.failOn("COUNTERS_DB", "COUNTERS_QUEUE_NAME_MAP", "redis is unreachable")
	ageAll(collectors...)

	// Trigger a collect so the failure is recorded and the generation moves.
	ch := make(chan prometheus.Metric, 10000)
	done := make(chan struct{})
	go func() {
		for _, collector := range collectors {
			collector.Collect(ch)
		}
		close(done)
	}()
	<-done
	close(ch)

	if _, err := gatherer.Gather(); err != nil {
		t.Fatalf("gather after failure failed: %v", err)
	}
	if atomic.LoadInt32(&underlying.calls) == warmCalls {
		t.Fatal("gather cache served stale output after a collector failure")
	}
}

// TestCachedGathererSingleFlight ensures concurrent scrapes that all hit an
// expired cache share a single underlying gather.
func TestCachedGathererSingleFlight(t *testing.T) {
	underlying := &countingGatherer{delay: 40 * time.Millisecond}
	gatherer := &cachedGatherer{underlying: underlying}

	// A stub collector whose cache has already expired forces every scrape to
	// request a regather.
	stub := &stubVersionedCollector{validUntil: time.Now().Add(-time.Second)}
	gatherer.collectors = []prometheus.Collector{stub}

	const concurrency = 24
	var wg sync.WaitGroup
	wg.Add(concurrency)
	for i := 0; i < concurrency; i++ {
		go func() {
			defer wg.Done()
			if _, err := gatherer.Gather(); err != nil {
				t.Errorf("gather failed: %v", err)
			}
		}()
	}
	wg.Wait()

	if calls := atomic.LoadInt32(&underlying.calls); calls != 1 {
		t.Fatalf("expected 1 underlying gather for %d concurrent scrapes, got %d", concurrency, calls)
	}
}

type stubVersionedCollector struct {
	generation uint64
	validUntil time.Time
}

func (s *stubVersionedCollector) cacheState() (uint64, time.Time) {
	return s.generation, s.validUntil
}

func (s *stubVersionedCollector) Describe(chan<- *prometheus.Desc) {}
func (s *stubVersionedCollector) Collect(chan<- prometheus.Metric) {}

func setRedisProvider(reader *fakeReader) func() {
	original := redisClientProvider
	redisClientProvider = func() (redisReader, error) { return reader, nil }

	return func() { redisClientProvider = original }
}
