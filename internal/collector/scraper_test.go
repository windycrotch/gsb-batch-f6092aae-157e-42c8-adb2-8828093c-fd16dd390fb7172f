package collector

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/promlog"
)

func testLogger() log.Logger {
	return promlog.New(&promlog.Config{})
}

func descPair(name string) (*prometheus.Desc, *prometheus.Desc) {
	return prometheus.NewDesc("test_"+name+"_duration_seconds", "", nil, nil),
		prometheus.NewDesc("test_"+name+"_collector_success", "", nil, nil)
}

func gaugeValue(t *testing.T, metric prometheus.Metric) float64 {
	t.Helper()

	written := &dto.Metric{}
	if err := metric.Write(written); err != nil {
		t.Fatalf("failed to serialize metric: %v", err)
	}
	if written.GetGauge() == nil {
		t.Fatalf("metric %q is not a gauge", written.String())
	}

	return written.GetGauge().GetValue()
}

// TestScraperCacheHitSkipsRedis ensures repeated scrapes inside the TTL never
// touch Redis.
func TestScraperCacheHitSkipsRedis(t *testing.T) {
	reader := newFakeReader()
	reader.seed("DB", "key", map[string]string{"value": "1"})

	duration, success := descPair("cache")
	s := &scraper{
		name:     "cache",
		logger:   testLogger(),
		client:   reader,
		ttl:      time.Minute,
		timeout:  time.Second,
		duration: duration,
		success:  success,
	}

	var calls int32
	s.fn = func(ctx context.Context, client redisReader) ([]prometheus.Metric, error) {
		atomic.AddInt32(&calls, 1)
		_, err := client.HgetAllFromDb(ctx, "DB", "key")
		return nil, err
	}

	for i := 0; i < 5; i++ {
		if _, err := s.collect(); err != nil {
			t.Fatalf("scrape %d failed: %v", i, err)
		}
	}

	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("expected exactly one redis read within TTL, got %d", got)
	}
}

// TestScraperExpiryReadsRedisAgain ensures a scrape after the TTL goes back to
// Redis.
func TestScraperExpiryReadsRedisAgain(t *testing.T) {
	reader := newFakeReader()
	reader.seed("DB", "key", map[string]string{"value": "1"})

	duration, success := descPair("expiry")
	s := &scraper{
		name:     "expiry",
		logger:   testLogger(),
		client:   reader,
		ttl:      20 * time.Millisecond,
		timeout:  time.Second,
		duration: duration,
		success:  success,
	}

	var calls int32
	s.fn = func(ctx context.Context, client redisReader) ([]prometheus.Metric, error) {
		atomic.AddInt32(&calls, 1)
		_, err := client.HgetAllFromDb(ctx, "DB", "key")
		return nil, err
	}

	if _, err := s.collect(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	if _, err := s.collect(); err != nil {
		t.Fatal(err)
	}

	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("expected a second redis read after TTL expiry, got %d calls", got)
	}
}

// TestScraperFailureDropsStaleDataAndRecovers covers the contract that matters
// for Redis outages: no stale data after a failure, success=0, and an
// immediate retry (not a cached 15s answer) once Redis comes back.
func TestScraperFailureDropsStaleDataAndRecovers(t *testing.T) {
	reader := newFakeReader()
	reader.seed("DB", "key", map[string]string{"value": "1"})

	duration, success := descPair("recovery")
	dataDesc := prometheus.NewDesc("test_recovery_value", "", nil, nil)

	s := &scraper{
		name:     "recovery",
		logger:   testLogger(),
		client:   reader,
		ttl:      time.Minute,
		timeout:  time.Second,
		duration: duration,
		success:  success,
	}

	s.fn = func(ctx context.Context, client redisReader) ([]prometheus.Metric, error) {
		data, err := client.HgetAllFromDb(ctx, "DB", "key")
		if err != nil {
			// Return partial data together with the error: it must never leak.
			return []prometheus.Metric{
				prometheus.MustNewConstMetric(dataDesc, prometheus.GaugeValue, 42),
			}, err
		}
		return []prometheus.Metric{
			prometheus.MustNewConstMetric(dataDesc, prometheus.GaugeValue, parseValue(data["value"])),
		}, nil
	}

	// Healthy scrape: one data metric plus duration and success.
	metrics, err := s.collect()
	if err != nil {
		t.Fatalf("healthy scrape failed: %v", err)
	}
	if len(metrics) != 3 {
		t.Fatalf("expected 3 metrics on success, got %d", len(metrics))
	}
	if value := gaugeValue(t, metrics[0]); value != 1 {
		t.Fatalf("expected data value 1, got %v", value)
	}

	// Redis breaks right when the cached entry expires: this scrape must go to
	// Redis, report failure and emit no data.
	reader.failOn("DB", "key", "connection refused")
	ageCache(s, time.Hour)

	metrics, err = s.collect()
	if err == nil {
		t.Fatal("expected scrape error")
	}
	if len(metrics) != 2 {
		t.Fatalf("failed scrape must only emit duration+success, got %d metrics", len(metrics))
	}
	if value := gaugeValue(t, metrics[1]); value != 0 {
		t.Fatalf("failed scrape must expose collector_success=0, got %v", value)
	}

	// Redis recovers AND the value changes. The failure cleared the cache, so
	// the very next scrape must go back to Redis immediately instead of serving
	// the data cached before the outage.
	reader.recoverAll()
	reader.seed("DB", "key", map[string]string{"value": "7"})

	metrics, err = s.collect()
	if err != nil {
		t.Fatalf("scrape after recovery failed: %v", err)
	}
	if len(metrics) != 3 {
		t.Fatalf("expected recovered scrape to emit data again, got %d metrics", len(metrics))
	}
	if value := gaugeValue(t, metrics[0]); value != 7 {
		t.Fatalf("recovered scrape did not read the new value, got %v", value)
	}
}

func parseValue(value string) float64 {
	var parsed float64
	if _, err := fmt.Sscanf(value, "%f", &parsed); err != nil {
		return -1
	}
	return parsed
}

// ageCache moves the cached entry's timestamp into the past so the next scrape
// is forced past the TTL without sleeping.
func ageCache(s *scraper, age time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cachedAt = s.cachedAt.Add(-age)
}

// TestScraperSingleFlight ensures concurrent scrapes of one collector share a
// single Redis read.
func TestScraperSingleFlight(t *testing.T) {
	reader := newFakeReader()
	reader.seed("DB", "key", map[string]string{"value": "1"})
	reader.setDelay(50 * time.Millisecond)

	duration, success := descPair("flight")
	s := &scraper{
		name:     "flight",
		logger:   testLogger(),
		client:   reader,
		ttl:      time.Minute,
		timeout:  5 * time.Second,
		duration: duration,
		success:  success,
	}

	var calls int32
	s.fn = func(ctx context.Context, client redisReader) ([]prometheus.Metric, error) {
		atomic.AddInt32(&calls, 1)
		_, err := client.HgetAllFromDb(ctx, "DB", "key")
		return nil, err
	}

	const concurrency = 32
	var wg sync.WaitGroup
	wg.Add(concurrency)
	for i := 0; i < concurrency; i++ {
		go func() {
			defer wg.Done()
			if _, err := s.collect(); err != nil {
				t.Errorf("concurrent scrape failed: %v", err)
			}
		}()
	}
	wg.Wait()

	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("expected a single real redis read for %d concurrent scrapes, got %d", concurrency, got)
	}
}

// TestScraperTimeout ensures a hung Redis read cannot block a scrape beyond the
// configured timeout.
func TestScraperTimeout(t *testing.T) {
	reader := newFakeReader()
	reader.seed("DB", "key", map[string]string{"value": "1"})
	reader.block = make(chan struct{}) // never released

	duration, success := descPair("timeout")
	s := &scraper{
		name:     "timeout",
		logger:   testLogger(),
		client:   reader,
		ttl:      time.Minute,
		timeout:  100 * time.Millisecond,
		duration: duration,
		success:  success,
	}

	s.fn = func(ctx context.Context, client redisReader) ([]prometheus.Metric, error) {
		_, err := client.HgetAllFromDb(ctx, "DB", "key")
		return nil, err
	}

	start := time.Now()
	if _, err := s.collect(); err == nil {
		t.Fatal("expected timeout error")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("scrape blocked for %v despite a 100ms timeout", elapsed)
	}
}
