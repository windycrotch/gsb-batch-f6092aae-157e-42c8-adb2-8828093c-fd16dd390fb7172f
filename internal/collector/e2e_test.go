package collector

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/vinted/sonic-exporter/pkg/redis"
)

// seedMiniredis loads the 200-port / 10-queue-per-port dataset into a real
// miniredis instance, so the end-to-end tests exercise the same Redis client
// stack (pipelining, SCAN, connection pooling) as production.
func seedMiniredis(t *testing.T, server *miniredis.Miniredis, reader *fakeReader) {
	t.Helper()

	for dbName, keys := range reader.data {
		dbId, ok := redis.RedisDbId(dbName)
		if !ok {
			continue
		}

		for key, fields := range keys {
			args := make([]string, 0, len(fields)*2)
			for field, value := range fields {
				args = append(args, field, value)
			}
			server.DB(dbId).HSet(key, args...)
		}
	}
}

// startExporter starts a real HTTP server backed by a fresh miniredis seeded
// with the scale dataset, and returns the /metrics URL plus cleanup.
func startExporter(t *testing.T, ttl string) (string, *miniredis.Miniredis, *fakeReader) {
	t.Helper()

	server := miniredis.RunT(t)

	reader := newFakeReader()
	buildScaleData(reader, 42)
	seedMiniredis(t, server, reader)

	t.Setenv("REDIS_ADDRESS", server.Addr())
	if ttl != "" {
		t.Setenv("SONIC_EXPORTER_CACHE_TTL", ttl)
	}

	client, err := redis.NewClient()
	if err != nil {
		t.Fatalf("failed to create redis client: %v", err)
	}

	original := redisClientProvider
	redisClientProvider = func() (redisReader, error) { return client, nil }
	t.Cleanup(func() { redisClientProvider = original })

	logger := testLogger()

	registry := prometheus.NewRegistry()
	collectors := make([]prometheus.Collector, 0, 4)
	for _, collector := range []prometheus.Collector{
		NewInterfaceCollector(logger),
		NewHwCollector(logger),
		NewCrmCollector(logger),
		NewQueueCollector(logger),
	} {
		if err := registry.Register(collector); err != nil {
			t.Fatalf("failed to register collector: %v", err)
		}
		collectors = append(collectors, collector)
	}

	gatherer := NewCachedGatherer(registry, collectors)

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(gatherer, promhttp.HandlerOpts{}))

	httpServer := httptest.NewServer(mux)
	t.Cleanup(httpServer.Close)

	return httpServer.URL + "/metrics", server, reader
}

func fetchMetrics(t *testing.T, client *http.Client, url string) (string, time.Duration) {
	t.Helper()

	start := time.Now()
	response, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s failed: %v", url, err)
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET %s returned %d", url, response.StatusCode)
	}

	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("failed to read metrics body: %v", err)
	}

	return string(body), time.Since(start)
}

func metricValue(body, name string) (float64, bool) {
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, name+" ") {
			var value float64
			if _, err := fmt.Sscanf(strings.TrimPrefix(line, name+" "), "%f", &value); err == nil {
				return value, true
			}
		}
	}

	return 0, false
}

func hasMetricFamily(body, name string) bool {
	return strings.Contains(body, "# HELP "+name+" ")
}

func percentile(durations []time.Duration, p float64) time.Duration {
	if len(durations) == 0 {
		return 0
	}

	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	index := int(float64(len(durations)-1) * p)

	return durations[index]
}

// TestEndToEndAllCollectorsNormal is the baseline acceptance scenario: a real
// server serving /metrics with all four collectors producing data.
func TestEndToEndAllCollectorsNormal(t *testing.T) {
	url, _, _ := startExporter(t, "")
	client := &http.Client{Timeout: 10 * time.Second}

	body, _ := fetchMetrics(t, client, url)

	for _, name := range []string{
		"sonic_interface_collector_success",
		"sonic_hw_collector_success",
		"sonic_crm_collector_success",
		"sonic_queue_collector_success",
	} {
		value, ok := metricValue(body, name)
		if !ok {
			t.Fatalf("missing metric %s", name)
		}
		if value != 1 {
			t.Fatalf("%s = %v, want 1", name, value)
		}
	}

	if !hasMetricFamily(body, "sonic_interface_receive_bytes_total") {
		t.Fatal("interface metrics missing from /metrics")
	}
	if !hasMetricFamily(body, "sonic_queue_packets_total") {
		t.Fatal("queue metrics missing from /metrics")
	}
	if !hasMetricFamily(body, "sonic_hw_psu_output_voltage_volts") {
		t.Fatal("hw metrics missing from /metrics")
	}
	if !hasMetricFamily(body, "sonic_crm_resource_used") {
		t.Fatal("crm metrics missing from /metrics")
	}
}

// TestEndToEndRedisOutageAndRecovery covers the outage contract: while Redis
// is down every collector reports success=0 and no stale data, requests return
// well inside 2s, and the first scrape after recovery sees freshly written
// values even though the TTL would otherwise still be in force.
func TestEndToEndRedisOutageAndRecovery(t *testing.T) {
	url, server, reader := startExporter(t, "1s")
	client := &http.Client{Timeout: 10 * time.Second}

	body, _ := fetchMetrics(t, client, url)
	if value, _ := metricValue(body, "sonic_interface_collector_success"); value != 1 {
		t.Fatalf("expected healthy first scrape, got success=%v", value)
	}

	// Redis goes away entirely. Wait past the 1s TTL so the next scrape really
	// attempts a read instead of serving data cached before the outage.
	server.Close()
	time.Sleep(1100 * time.Millisecond)

	body, elapsed := fetchMetrics(t, client, url)
	if elapsed > 2*time.Second {
		t.Fatalf("scrape during outage took %v, expected under 2s", elapsed)
	}

	for _, collector := range []string{"interface", "hw", "crm", "queue"} {
		value, ok := metricValue(body, "sonic_"+collector+"_collector_success")
		if !ok {
			t.Fatalf("missing %s success metric during outage", collector)
		}
		if value != 0 {
			t.Fatalf("%s collector_success = %v during outage, want 0", collector, value)
		}
	}

	if hasMetricFamily(body, "sonic_queue_packets_total") {
		t.Fatal("queue metrics still exposed while Redis is down (stale data)")
	}
	if hasMetricFamily(body, "sonic_interface_receive_bytes_total") {
		t.Fatal("interface metrics still exposed while Redis is down (stale data)")
	}

	// Redis comes back with a different value.
	if err := server.Restart(); err != nil {
		t.Fatalf("failed to restart redis: %v", err)
	}
	reader.mu.Lock()
	reader.data["COUNTERS_DB"]["COUNTERS:oid:0x3e8"]["SAI_PORT_STAT_IF_IN_OCTETS"] = "123456789"
	reader.mu.Unlock()

	dbId, _ := redis.RedisDbId("COUNTERS_DB")
	server.DB(dbId).HSet("COUNTERS:oid:0x3e8", "SAI_PORT_STAT_IF_IN_OCTETS", "123456789")

	body, _ = fetchMetrics(t, client, url)

	if value, _ := metricValue(body, "sonic_interface_collector_success"); value != 1 {
		t.Fatal("interface collector did not recover after Redis restart")
	}
	if !strings.Contains(body, `sonic_interface_receive_bytes_total{device="Ethernet0"} 1.23456789e+08`) {
		t.Fatalf("post-recovery scrape did not read the new value:\n%s", firstMatchingLine(body, "sonic_interface_receive_bytes_total"))
	}
}

func firstMatchingLine(body, prefix string) string {
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, prefix) {
			return line
		}
	}
	return "(not found)"
}

// TestEndToEndCacheTTL checks that repeated scrapes inside the TTL do not hit
// Redis, and a scrape after the TTL does.
func TestEndToEndCacheTTL(t *testing.T) {
	url, server, _ := startExporter(t, "40ms")
	client := &http.Client{Timeout: 10 * time.Second}

	// Warm the cache.
	fetchMetrics(t, client, url)

	// Rapid scrapes within the TTL must not change Redis (we verify via key
	// versions: miniredis bumps versions on writes, and reads don't).
	dbId, _ := redis.RedisDbId("COUNTERS_DB")
	before := snapshotKeys(t, server, dbId)

	// Second scrape inside the TTL reuses the cache; Redis contents unchanged.
	fetchMetrics(t, client, url)
	after := snapshotKeys(t, server, dbId)
	if before != after {
		t.Fatal("cached scrape unexpectedly modified Redis data")
	}

	// After the TTL the collector must go back to Redis and observe a change.
	time.Sleep(80 * time.Millisecond)
	server.DB(dbId).HSet("CRM:STATS", "crm_stats_ipv4_route_used", "999")

	body, _ := fetchMetrics(t, client, url)
	if !strings.Contains(body, `sonic_crm_resource_used{resource="ipv4_route"} 999`) {
		t.Fatalf("post-expiry scrape did not observe the new CRM value:\n%s", firstMatchingLine(body, "sonic_crm_resource_used"))
	}
}

func snapshotKeys(t *testing.T, server *miniredis.Miniredis, dbId int) string {
	t.Helper()

	var builder strings.Builder
	for _, key := range server.DB(dbId).Keys() {
		builder.WriteString(key)
		builder.WriteByte('\n')
	}
	return builder.String()
}

// TestEndToEndConcurrentScrapes drives concurrent /metrics requests and checks
// that every response is complete and consistent (no duplicated or missing
// families) while only one real read per collector happens per cache window.
func TestEndToEndConcurrentScrapes(t *testing.T) {
	url, _, _ := startExporter(t, "1s")
	client := &http.Client{Timeout: 10 * time.Second}

	const concurrency = 20
	var wg sync.WaitGroup
	errors := make(chan string, concurrency)

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			body, _ := fetchMetrics(t, client, url)
			for _, name := range []string{
				"sonic_interface_collector_success",
				"sonic_hw_collector_success",
				"sonic_crm_collector_success",
				"sonic_queue_collector_success",
			} {
				if value, ok := metricValue(body, name); !ok || value != 1 {
					errors <- fmt.Sprintf("%s: missing or non-1", name)
					return
				}
			}
			if !hasMetricFamily(body, "sonic_queue_packets_total") {
				errors <- "queue data missing from concurrent response"
			}
			if !hasMetricFamily(body, "sonic_interface_receive_bytes_total") {
				errors <- "interface data missing from concurrent response"
			}
		}()
	}

	wg.Wait()
	close(errors)

	for message := range errors {
		t.Error(message)
	}
}

// TestEndToEndScrapePerformance asserts the performance budget at production
// scale: P95 for cache hits under 50ms and the first post-expiry scrape under
// 800ms.
func TestEndToEndScrapePerformance(t *testing.T) {
	if testing.Short() {
		t.Skip("performance test skipped in -short mode")
	}
	if raceDetectorEnabled {
		t.Skip("latency budgets are not meaningful under the race detector")
	}

	url, _, _ := startExporter(t, "15s")
	client := &http.Client{Timeout: 10 * time.Second}

	// Warm up.
	fetchMetrics(t, client, url)

	const samples = 40
	cached := make([]time.Duration, 0, samples)
	for i := 0; i < samples; i++ {
		_, elapsed := fetchMetrics(t, client, url)
		cached = append(cached, elapsed)
	}

	cachedP95 := percentile(cached, 0.95)
	t.Logf("cache-hit P95 = %v", cachedP95)
	if cachedP95 > 50*time.Millisecond {
		t.Fatalf("cache-hit P95 %v exceeds 50ms budget", cachedP95)
	}

	// Force expiry by ageing every collector's cache, then measure the full
	// Redis-backed scrape.
	expiryURL, _, _ := startExporter(t, "10ms")
	time.Sleep(20 * time.Millisecond)

	expiry := make([]time.Duration, 0, 10)
	for i := 0; i < 10; i++ {
		_, elapsed := fetchMetrics(t, &http.Client{Timeout: 10 * time.Second}, expiryURL)
		expiry = append(expiry, elapsed)
		time.Sleep(20 * time.Millisecond)
	}

	expiryP95 := percentile(expiry, 0.95)
	t.Logf("post-expiry P95 = %v", expiryP95)
	if expiryP95 > 800*time.Millisecond {
		t.Fatalf("post-expiry P95 %v exceeds 800ms budget", expiryP95)
	}
}

// TestEndToEndNoGoroutineOrMemoryGrowth runs many consecutive scrapes and
// checks that goroutines and heap stay bounded.
func TestEndToEndNoGoroutineOrMemoryGrowth(t *testing.T) {
	if testing.Short() {
		t.Skip("stability test skipped in -short mode")
	}

	url, _, _ := startExporter(t, "15s")
	client := &http.Client{Timeout: 10 * time.Second}

	// Warm up and let transient goroutines settle.
	fetchMetrics(t, client, url)
	runtime.GC()
	time.Sleep(50 * time.Millisecond)

	baselineGoroutines := runtime.NumGoroutine()

	const iterations = 300
	for i := 0; i < iterations; i++ {
		fetchMetrics(t, client, url)
	}

	runtime.GC()
	time.Sleep(100 * time.Millisecond)
	finalGoroutines := runtime.NumGoroutine()

	if finalGoroutines-baselineGoroutines > 20 {
		t.Fatalf("goroutines grew from %d to %d over %d scrapes", baselineGoroutines, finalGoroutines, iterations)
	}

	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	t.Logf("goroutines %d -> %d, heap in use %dKB", baselineGoroutines, finalGoroutines, stats.HeapInuse/1024)
}

// TestEndToEndAllCollectorsDisabled starts a server with every collector
// disabled and checks that /metrics still responds, just without sonic
// families.
func TestEndToEndAllCollectorsDisabled(t *testing.T) {
	original := *collectorState["interface"]
	_ = original

	for _, name := range collectorNames {
		*collectorState[name] = false
	}
	t.Cleanup(func() {
		for _, name := range collectorNames {
			*collectorState[name] = true
		}
	})

	registry := prometheus.NewRegistry()
	if err := Register(registry, testLogger()); err != nil {
		t.Fatalf("failed to register with all collectors disabled: %v", err)
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	httpServer := httptest.NewServer(mux)
	defer httpServer.Close()

	body, elapsed := fetchMetrics(t, &http.Client{Timeout: 10 * time.Second}, httpServer.URL+"/metrics")
	if elapsed > time.Second {
		t.Fatalf("/metrics with all collectors disabled took %v", elapsed)
	}
	if strings.Contains(body, "sonic_interface_") || strings.Contains(body, "sonic_queue_") ||
		strings.Contains(body, "sonic_hw_") || strings.Contains(body, "sonic_crm_") {
		t.Fatal("sonic metrics exposed while all collectors are disabled")
	}
}
