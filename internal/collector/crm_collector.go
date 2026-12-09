package collector

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
)

type crmCollector struct {
	crmResourceAvailable    *prometheus.Desc
	crmResourceUsed         *prometheus.Desc
	crmAclResourceAvailable *prometheus.Desc
	crmAclResourceUsed      *prometheus.Desc
	scrapeDuration          *prometheus.Desc
	scrapeCollectorSuccess  *prometheus.Desc
	scraper                 *scraper
}

func NewCrmCollector(logger log.Logger) *crmCollector {
	const (
		namespace = "sonic"
		subsystem = "crm"
	)

	collector := &crmCollector{
		crmResourceAvailable: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "resource_available"),
			"Maximum available value for a resource", []string{"resource"}, nil),
		crmResourceUsed: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "resource_used"),
			"Used value for a resource", []string{"resource"}, nil),
		crmAclResourceAvailable: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "acl_resource_available"),
			"Maximum available value for an ACL resource", []string{"acl_target", "resource"}, nil),
		crmAclResourceUsed: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "acl_resource_used"),
			"Used value for an ACL resource", []string{"acl_target", "resource"}, nil),
		scrapeDuration: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "scrape_duration_seconds"),
			"Time it took for prometheus to scrape sonic crm metrics", nil, nil),
		scrapeCollectorSuccess: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "collector_success"),
			"Whether crm collector succeeded", nil, nil),
	}

	collector.scraper = newScraper(subsystem, logger, collector.scrapeDuration, collector.scrapeCollectorSuccess, collector.scrapeMetrics)

	return collector
}

func (collector *crmCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- collector.crmResourceAvailable
	ch <- collector.crmResourceUsed
	ch <- collector.crmAclResourceAvailable
	ch <- collector.crmAclResourceUsed
	ch <- collector.scrapeDuration
	ch <- collector.scrapeCollectorSuccess
}

// cacheState lets the gather cache reuse work while this collector's cache is
// still valid.
func (collector *crmCollector) cacheState() (uint64, time.Time) {
	return collector.scraper.cacheState()
}

func (collector *crmCollector) Collect(ch chan<- prometheus.Metric) {
	collector.scraper.Collect(ch)
}

func (collector *crmCollector) scrapeMetrics(ctx context.Context, redisClient redisReader) ([]prometheus.Metric, error) {
	crmStats, err := redisClient.HgetAllFromDb(ctx, "COUNTERS_DB", "CRM:STATS")
	if err != nil {
		return nil, fmt.Errorf("redis read failed: %w", err)
	}

	crmAclKeys, err := redisClient.ScanKeysFromDb(ctx, "COUNTERS_DB", "CRM:ACL_STATS:*")
	if err != nil {
		return nil, fmt.Errorf("crm acl key scan failed: %w", err)
	}

	crmAclStats, err := redisClient.HgetAllManyFromDb(ctx, "COUNTERS_DB", crmAclKeys)
	if err != nil {
		return nil, fmt.Errorf("crm acl stats collection failed: %w", err)
	}

	metrics := make([]prometheus.Metric, 0, len(crmStats)+len(crmAclKeys)*4)

	if err := collector.collectCrmStatsCounters(&metrics, crmStats); err != nil {
		return nil, fmt.Errorf("crm stats collection failed: %w", err)
	}

	if err := collector.collectCrmAclStats(&metrics, crmAclKeys, crmAclStats); err != nil {
		return nil, fmt.Errorf("crm acl stats collection failed: %w", err)
	}

	return metrics, nil
}

func (collector *crmCollector) collectCrmStatsCounters(metrics *[]prometheus.Metric, crmStats map[string]string) error {
	for stat, value := range crmStats {
		parsedValue, err := parseFloat(value)
		if err != nil {
			return fmt.Errorf("value parse failed: %w", err)
		}

		if strings.HasSuffix(stat, "available") {
			label := strings.TrimSuffix(strings.TrimPrefix(stat, "crm_stats_"), "_available")
			*metrics = append(*metrics, prometheus.MustNewConstMetric(
				collector.crmResourceAvailable, prometheus.GaugeValue, parsedValue, label,
			))
		}

		if strings.HasSuffix(stat, "used") {
			label := strings.TrimSuffix(strings.TrimPrefix(stat, "crm_stats_"), "_used")
			*metrics = append(*metrics, prometheus.MustNewConstMetric(
				collector.crmResourceUsed, prometheus.GaugeValue, parsedValue, label,
			))
		}
	}

	return nil
}

func (collector *crmCollector) collectCrmAclStats(metrics *[]prometheus.Metric, crmAclKeys []string, crmAclStats map[string]map[string]string) error {
	for _, key := range crmAclKeys {
		parts := strings.Split(key, ":")
		if len(parts) < 3 {
			continue
		}
		aclTarget := strings.ToLower(strings.Join(parts[2:], "_"))

		for stat, value := range crmAclStats[key] {
			parsedValue, err := parseFloat(value)
			if err != nil {
				return fmt.Errorf("value parse failed: %w", err)
			}

			if strings.HasSuffix(stat, "available") {
				label := strings.TrimSuffix(strings.TrimPrefix(stat, "crm_stats_"), "_available")
				*metrics = append(*metrics, prometheus.MustNewConstMetric(
					collector.crmAclResourceAvailable, prometheus.GaugeValue, parsedValue, aclTarget, label,
				))
			}

			if strings.HasSuffix(stat, "used") {
				label := strings.TrimSuffix(strings.TrimPrefix(stat, "crm_stats_"), "_used")
				*metrics = append(*metrics, prometheus.MustNewConstMetric(
					collector.crmAclResourceUsed, prometheus.GaugeValue, parsedValue, aclTarget, label,
				))
			}
		}
	}

	return nil
}
