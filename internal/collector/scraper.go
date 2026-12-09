package collector

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/vinted/sonic-exporter/pkg/redis"
)

const (
	defaultCacheTTL      = 15 * time.Second
	defaultScrapeTimeout = 1500 * time.Millisecond
)

// Both values can be overridden through the environment, which makes it
// possible to exercise cache expiry in integration tests without waiting for
// the production default. They are read when the collectors are created.
func cacheTTL() time.Duration {
	return envDuration("SONIC_EXPORTER_CACHE_TTL", defaultCacheTTL)
}

func scrapeTimeout() time.Duration {
	return envDuration("SONIC_EXPORTER_SCRAPE_TIMEOUT", defaultScrapeTimeout)
}

func envDuration(name string, fallback time.Duration) time.Duration {
	if value := os.Getenv(name); value != "" {
		if parsed, err := time.ParseDuration(value); err == nil && parsed > 0 {
			return parsed
		}
	}

	return fallback
}

// redisReader is the subset of the Redis client the collectors need. It makes
// the read path easy to fake in tests.
type redisReader interface {
	HgetAllFromDb(ctx context.Context, dbName, key string) (map[string]string, error)
	HgetAllManyFromDb(ctx context.Context, dbName string, keys []string) (map[string]map[string]string, error)
	ScanKeysFromDb(ctx context.Context, dbName, pattern string) ([]string, error)
}

// newRedisClient is a package variable so tests can substitute a fake reader.
var newRedisClient = func() (redisReader, error) {
	client, err := redis.NewClient()
	if err != nil {
		return nil, err
	}

	return client, nil
}

// One shared client for the whole process. It creates the connection pool for
// every SONiC database up front and reconnects lazily, so a scrape never has to
// build a new client (or mutate shared state) while holding a lock.
var (
	sharedClientOnce sync.Once
	sharedClient     redisReader
	sharedClientErr  error
)

func getRedisClient() (redisReader, error) {
	sharedClientOnce.Do(func() {
		sharedClient, sharedClientErr = newRedisClient()
	})

	return sharedClient, sharedClientErr
}

// redisClientProvider is used by newScraper; tests replace it with a fake.
var redisClientProvider = getRedisClient

// scrapeFunc performs the actual Redis reads and returns a complete, freshly
// built metric set. It must return a nil data slice together with an error when
// any read fails, so a partial result is never published.
type scrapeFunc func(ctx context.Context, client redisReader) ([]prometheus.Metric, error)

type scrapeCall struct {
	done    chan struct{}
	metrics []prometheus.Metric
	err     error
}

// scraper adds TTL caching, single-flight de-duplication and bounded scrape
// timeouts on top of a collector's scrape function.
//
// Guarantees:
//   - within the cache TTL no Redis command is issued;
//   - concurrent scrapes of the same collector share exactly one Redis read;
//   - a failed scrape is never cached and never serves previously cached data,
//     so the next scrape after a failure goes back to Redis immediately.
type scraper struct {
	name      string
	logger    log.Logger
	client    redisReader
	clientErr error
	fn        scrapeFunc
	ttl       time.Duration
	timeout   time.Duration

	duration *prometheus.Desc
	success  *prometheus.Desc

	mu         sync.Mutex
	cached     []prometheus.Metric
	cachedAt   time.Time
	cacheValid bool
	inflight   *scrapeCall
	generation uint64
}

// cacheState implements versionedCollector for the gather cache.
func (s *scraper) cacheState() (uint64, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.cacheValid {
		return s.generation, time.Time{}
	}

	return s.generation, s.cachedAt.Add(s.ttl)
}

func newScraper(name string, logger log.Logger, duration, success *prometheus.Desc, fn scrapeFunc) *scraper {
	client, clientErr := redisClientProvider()

	return &scraper{
		name:      name,
		logger:    logger,
		client:    client,
		clientErr: clientErr,
		fn:        fn,
		ttl:       cacheTTL(),
		timeout:   scrapeTimeout(),
		duration:  duration,
		success:   success,
	}
}

func (s *scraper) Collect(ch chan<- prometheus.Metric) {
	metrics, err := s.collect()

	if err != nil {
		level.Error(s.logger).Log("msg", "Collector scrape failed", "collector", s.name, "err", err)
	}

	for _, metric := range metrics {
		ch <- metric
	}
}

func (s *scraper) collect() ([]prometheus.Metric, error) {
	s.mu.Lock()

	if s.cacheValid && time.Since(s.cachedAt) < s.ttl {
		cached := s.cached
		s.mu.Unlock()

		level.Debug(s.logger).Log("msg", "Returning metrics from cache", "collector", s.name)

		return cached, nil
	}

	// Another scrape of this collector already talks to Redis: wait for it and
	// reuse its result instead of issuing a second read.
	if call := s.inflight; call != nil {
		s.mu.Unlock()
		<-call.done

		return call.metrics, call.err
	}

	call := &scrapeCall{done: make(chan struct{})}
	s.inflight = call
	s.mu.Unlock()

	// The leader performs exactly one read. Everything that publishes a result
	// (including cleaning up after a panic) happens in the deferred block so a
	// waiter can never block forever on call.done.
	func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				call.metrics, call.err = nil, fmt.Errorf("collector scrape panicked: %v", recovered)
			}

			s.mu.Lock()
			if call.err == nil {
				s.cached = call.metrics
				s.cachedAt = time.Now()
				s.cacheValid = true
			} else {
				// Never keep or serve stale data after a failure. Clearing the
				// cache also makes the next scrape bypass the TTL and retry
				// Redis, which is how recovery after a short outage is picked
				// up immediately.
				s.cached = nil
				s.cacheValid = false
			}
			// Always bump the generation: it tells the gather cache that the
			// collector's output changed, whether it was refreshed or dropped.
			s.generation++
			s.inflight = nil
			s.mu.Unlock()

			close(call.done)
		}()

		start := time.Now()
		data, err := s.run()
		call.metrics, call.err = s.build(data, err, time.Since(start))
	}()

	return call.metrics, call.err
}

func (s *scraper) run() ([]prometheus.Metric, error) {
	if s.clientErr != nil {
		return nil, s.clientErr
	}

	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()

	return s.fn(ctx, s.client)
}

func (s *scraper) build(data []prometheus.Metric, scrapeErr error, elapsed time.Duration) ([]prometheus.Metric, error) {
	success := 0.0
	if scrapeErr != nil {
		// Drop any partially collected data.
		data = nil
	} else {
		success = 1
	}

	metrics := make([]prometheus.Metric, 0, len(data)+2)
	metrics = append(metrics, data...)
	metrics = append(metrics,
		prometheus.MustNewConstMetric(s.duration, prometheus.GaugeValue, elapsed.Seconds()),
		prometheus.MustNewConstMetric(s.success, prometheus.GaugeValue, success),
	)

	return metrics, scrapeErr
}
