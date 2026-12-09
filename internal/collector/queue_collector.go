package collector

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
)

type queueCollector struct {
	queuePackets              *prometheus.Desc
	queueBytes                *prometheus.Desc
	queueDroppedPackets       *prometheus.Desc
	queueDroppedBytes         *prometheus.Desc
	queueSharedWatermarkBytes *prometheus.Desc
	queueWatermarksBytes      *prometheus.Desc
	scrapeDuration            *prometheus.Desc
	scrapeCollectorSuccess    *prometheus.Desc
	scraper                   *scraper
}

func NewQueueCollector(logger log.Logger) *queueCollector {
	const (
		namespace = "sonic"
		subsystem = "queue"
	)

	collector := &queueCollector{
		queuePackets: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "packets_total"),
			"Number of packets in a queue", []string{"device", "queue"}, nil),
		queueBytes: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "bytes_total"),
			"Number of bytes in a queue", []string{"device", "queue"}, nil),
		queueDroppedPackets: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "dropped_packets_total"),
			"Number of dropped packets in a queue", []string{"device", "queue"}, nil),
		queueDroppedBytes: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "dropped_bytes_total"),
			"Number of dropped bytes in a queue", []string{"device", "queue"}, nil),
		queueSharedWatermarkBytes: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "shared_watermark_bytes_total"),
			"Number of shared watermark bytes in a queue", []string{"device", "queue"}, nil),
		queueWatermarksBytes: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "watermark_bytes_total"),
			"Network device property: watermarks of queue", []string{"device", "queue", "type", "watermark"}, nil),
		scrapeDuration: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "scrape_duration_seconds"),
			"Time it took for prometheus to scrape sonic queue metrics", nil, nil),
		scrapeCollectorSuccess: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "collector_success"),
			"Whether queue collector succeeded", nil, nil),
	}

	collector.scraper = newScraper(subsystem, logger, collector.scrapeDuration, collector.scrapeCollectorSuccess, collector.scrapeMetrics)

	return collector
}

// cacheState lets the gather cache reuse work while this collector's cache is
// still valid.
func (collector *queueCollector) cacheState() (uint64, time.Time) {
	return collector.scraper.cacheState()
}

func (collector *queueCollector) Collect(ch chan<- prometheus.Metric) {
	collector.scraper.Collect(ch)
}

func (collector *queueCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- collector.queuePackets
	ch <- collector.queueBytes
	ch <- collector.queueDroppedPackets
	ch <- collector.queueDroppedBytes
	ch <- collector.queueSharedWatermarkBytes
	ch <- collector.queueWatermarksBytes
	ch <- collector.scrapeDuration
	ch <- collector.scrapeCollectorSuccess
}

func (collector *queueCollector) scrapeMetrics(ctx context.Context, redisClient redisReader) ([]prometheus.Metric, error) {
	queues, err := redisClient.HgetAllFromDb(ctx, "COUNTERS_DB", "COUNTERS_QUEUE_NAME_MAP")
	if err != nil {
		return nil, fmt.Errorf("redis read failed: %w", err)
	}

	if len(queues) == 0 {
		return nil, nil
	}

	names := make([]string, 0, len(queues))
	counterKeys := make([]string, 0, len(queues))
	watermarkKeys := make([]string, 0, len(queues)*3)

	for queue, oid := range queues {
		names = append(names, queue)
		counterKeys = append(counterKeys, fmt.Sprintf("COUNTERS:%s", oid))

		for _, watermarkType := range []string{"USER", "PERSISTENT", "PERIODIC"} {
			watermarkKeys = append(watermarkKeys, fmt.Sprintf("%s_WATERMARKS:%s", watermarkType, oid))
		}
	}

	counters, err := redisClient.HgetAllManyFromDb(ctx, "COUNTERS_DB", counterKeys)
	if err != nil {
		return nil, fmt.Errorf("queue counters collection failed: %w", err)
	}

	watermarks, err := redisClient.HgetAllManyFromDb(ctx, "COUNTERS_DB", watermarkKeys)
	if err != nil {
		return nil, fmt.Errorf("queue watermarks collection failed: %w", err)
	}

	metrics := make([]prometheus.Metric, 0, len(names)*8)

	for _, queue := range names {
		parts := strings.SplitN(queue, ":", 2)
		if len(parts) != 2 {
			continue
		}
		interfaceName, queueNumber := parts[0], parts[1]

		if err := collector.collectQueueCounters(&metrics, interfaceName, queueNumber, counters[fmt.Sprintf("COUNTERS:%s", queues[queue])]); err != nil {
			return nil, fmt.Errorf("queue counters collection failed: %w", err)
		}

		if err := collector.collectQueueWatermarks(&metrics, interfaceName, queueNumber, queues[queue], watermarks); err != nil {
			return nil, fmt.Errorf("queue watermarks collection failed: %w", err)
		}
	}

	return metrics, nil
}

func (collector *queueCollector) collectQueueCounters(metrics *[]prometheus.Metric, interfaceName, queueNumber string, counters map[string]string) error {
	packets, err := parseFloat(counters["SAI_QUEUE_STAT_PACKETS"])
	if err != nil {
		return fmt.Errorf("value parse failed: %w", err)
	}

	bytes, err := parseFloat(counters["SAI_QUEUE_STAT_BYTES"])
	if err != nil {
		return fmt.Errorf("value parse failed: %w", err)
	}

	droppedPackets, err := parseFloat(counters["SAI_QUEUE_STAT_DROPPED_PACKETS"])
	if err != nil {
		return fmt.Errorf("value parse failed: %w", err)
	}

	droppedBytes, err := parseFloat(counters["SAI_QUEUE_STAT_DROPPED_BYTES"])
	if err != nil {
		return fmt.Errorf("value parse failed: %w", err)
	}

	sharedWatermarkBytes, err := parseFloat(counters["SAI_QUEUE_STAT_SHARED_WATERMARK_BYTES"])
	if err != nil {
		return fmt.Errorf("value parse failed: %w", err)
	}

	*metrics = append(*metrics,
		prometheus.MustNewConstMetric(collector.queuePackets, prometheus.CounterValue, packets, interfaceName, queueNumber),
		prometheus.MustNewConstMetric(collector.queueBytes, prometheus.CounterValue, bytes, interfaceName, queueNumber),
		prometheus.MustNewConstMetric(collector.queueDroppedPackets, prometheus.CounterValue, droppedPackets, interfaceName, queueNumber),
		prometheus.MustNewConstMetric(collector.queueDroppedBytes, prometheus.CounterValue, droppedBytes, interfaceName, queueNumber),
		prometheus.MustNewConstMetric(collector.queueSharedWatermarkBytes, prometheus.CounterValue, sharedWatermarkBytes, interfaceName, queueNumber),
	)

	return nil
}

func (collector *queueCollector) collectQueueWatermarks(metrics *[]prometheus.Metric, interfaceName, queueNumber, queueName string, watermarks map[string]map[string]string) error {
	const (
		watermarkPrefix = "SAI_QUEUE_STAT_"
		queuePrefix     = "SAI_INGRESS_PRIORITY_GROUP_STAT_"
		watermarkSuffix = "_WATERMARK_BYTES"
	)

	for _, watermarkType := range []string{"USER", "PERSISTENT", "PERIODIC"} {
		watermarksKey := fmt.Sprintf("%s_WATERMARKS:%s", watermarkType, queueName)

		for watermarkKey, value := range watermarks[watermarksKey] {
			watermarkValue, err := parseFloat(value)
			if err != nil {
				return fmt.Errorf("value parse failed: %w", err)
			}

			watermarkLabel := strings.TrimPrefix(watermarkKey, watermarkPrefix)
			watermarkLabel = strings.TrimPrefix(watermarkLabel, queuePrefix)
			watermarkLabel = strings.TrimSuffix(watermarkLabel, watermarkSuffix)

			*metrics = append(*metrics, prometheus.MustNewConstMetric(
				collector.queueWatermarksBytes, prometheus.CounterValue, watermarkValue,
				interfaceName, queueNumber, strings.ToLower(watermarkType), strings.ToLower(watermarkLabel),
			))
		}
	}

	return nil
}
