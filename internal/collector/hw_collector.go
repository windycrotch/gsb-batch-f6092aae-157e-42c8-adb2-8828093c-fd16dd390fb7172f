package collector

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
)

type hwCollector struct {
	hwPsuInfo                 *prometheus.Desc
	hwPsuInputVoltageVolts    *prometheus.Desc
	hwPsuInputCurrentAmperes  *prometheus.Desc
	hwPsuOutputVoltageVolts   *prometheus.Desc
	hwPsuOutputCurrentAmperes *prometheus.Desc
	hwPsuOperationalStatus    *prometheus.Desc
	hwPsuAvailableStatus      *prometheus.Desc
	hwPsuTemperatureCelsius   *prometheus.Desc
	hwFanRpm                  *prometheus.Desc
	hwFanOperationalStatus    *prometheus.Desc
	hwFanAvailableStatus      *prometheus.Desc
	hwChassisInfo             *prometheus.Desc
	scrapeDuration            *prometheus.Desc
	scrapeCollectorSuccess    *prometheus.Desc
	scraper                   *scraper
}

var fanKeyRegex = regexp.MustCompile(`(?i)FAN_INFO\|(PSU\d+|Fantray\d+)(\s|\-)(.+)`)

func NewHwCollector(logger log.Logger) *hwCollector {
	const (
		namespace = "sonic"
		subsystem = "hw"
	)

	collector := &hwCollector{
		hwPsuInfo: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "psu_info"),
			"Non-numeric data about PSU, value is always 1", []string{"slot", "serial", "model_name", "model"}, nil),
		hwPsuInputVoltageVolts: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "psu_input_voltage_volts"),
			"PSU input voltage", []string{"slot"}, nil),
		hwPsuInputCurrentAmperes: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "psu_input_current_amperes"),
			"PSU input current", []string{"slot"}, nil),
		hwPsuOutputVoltageVolts: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "psu_output_voltage_volts"),
			"PSU output voltage", []string{"slot"}, nil),
		hwPsuOutputCurrentAmperes: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "psu_output_current_amperes"),
			"PSU output current", []string{"slot"}, nil),
		hwPsuOperationalStatus: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "psu_operational_status"),
			"PSU operational status: 0(DOWN), 1(UP)", []string{"slot"}, nil),
		hwPsuAvailableStatus: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "psu_available_status"),
			"PSU availability status: not plugged in - 0, plugged in - 1", []string{"slot"}, nil),
		hwPsuTemperatureCelsius: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "psu_temperature_celsius"),
			"PSU temperature", []string{"slot"}, nil),
		hwFanRpm: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "fan_rpm"),
			"Fan RPM", []string{"name", "slot"}, nil),
		hwFanOperationalStatus: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "fan_operational_status"),
			"Fan operational status: 0(DOWN), 1(UP)", []string{"name", "slot"}, nil),
		hwFanAvailableStatus: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "fan_available_status"),
			"Fan availability status: not plugged in - 0, plugged in - 1", []string{"name", "slot"}, nil),
		hwChassisInfo: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "chassis_info"),
			"Non-numeric data about chassis, value is always 1", []string{"name", "psu_num", "serial", "model"}, nil),
		scrapeDuration: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "scrape_duration_seconds"),
			"Time it took for prometheus to scrape sonic hw metrics", nil, nil),
		scrapeCollectorSuccess: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "collector_success"),
			"Whether hw collector succeeded", nil, nil),
	}

	collector.scraper = newScraper(subsystem, logger, collector.scrapeDuration, collector.scrapeCollectorSuccess, collector.scrapeMetrics)

	return collector
}

func (collector *hwCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- collector.hwPsuInfo
	ch <- collector.hwPsuInputVoltageVolts
	ch <- collector.hwPsuInputCurrentAmperes
	ch <- collector.hwPsuOutputVoltageVolts
	ch <- collector.hwPsuOutputCurrentAmperes
	ch <- collector.hwPsuOperationalStatus
	ch <- collector.hwPsuAvailableStatus
	ch <- collector.hwPsuTemperatureCelsius
	ch <- collector.hwFanRpm
	ch <- collector.hwFanOperationalStatus
	ch <- collector.hwFanAvailableStatus
	ch <- collector.hwChassisInfo
	ch <- collector.scrapeDuration
	ch <- collector.scrapeCollectorSuccess
}

// cacheState lets the gather cache reuse work while this collector's cache is
// still valid.
func (collector *hwCollector) cacheState() (uint64, time.Time) {
	return collector.scraper.cacheState()
}

func (collector *hwCollector) Collect(ch chan<- prometheus.Metric) {
	collector.scraper.Collect(ch)
}

func (collector *hwCollector) scrapeMetrics(ctx context.Context, redisClient redisReader) ([]prometheus.Metric, error) {
	psuKeys, err := redisClient.ScanKeysFromDb(ctx, "STATE_DB", "PSU_INFO|PSU*")
	if err != nil {
		return nil, fmt.Errorf("psu key scan failed: %w", err)
	}

	fanKeys, err := redisClient.ScanKeysFromDb(ctx, "STATE_DB", "FAN_INFO|*")
	if err != nil {
		return nil, fmt.Errorf("fan key scan failed: %w", err)
	}

	chassisKeys, err := redisClient.ScanKeysFromDb(ctx, "STATE_DB", "CHASSIS_INFO|*")
	if err != nil {
		return nil, fmt.Errorf("chassis key scan failed: %w", err)
	}

	psuData, err := redisClient.HgetAllManyFromDb(ctx, "STATE_DB", psuKeys)
	if err != nil {
		return nil, fmt.Errorf("psu data collection failed: %w", err)
	}

	fanData, err := redisClient.HgetAllManyFromDb(ctx, "STATE_DB", fanKeys)
	if err != nil {
		return nil, fmt.Errorf("fan data collection failed: %w", err)
	}

	chassisData, err := redisClient.HgetAllManyFromDb(ctx, "STATE_DB", chassisKeys)
	if err != nil {
		return nil, fmt.Errorf("chassis data collection failed: %w", err)
	}

	metrics := make([]prometheus.Metric, 0, len(psuKeys)*7+len(fanKeys)*3+len(chassisKeys))

	if err := collector.collectPsuInfo(&metrics, psuKeys, psuData); err != nil {
		return nil, fmt.Errorf("hw psu info collection failed: %w", err)
	}

	if err := collector.collectFanInfo(&metrics, fanKeys, fanData); err != nil {
		return nil, fmt.Errorf("hw fan info collection failed: %w", err)
	}

	if err := collector.collectChassisInfo(&metrics, chassisKeys, chassisData); err != nil {
		return nil, fmt.Errorf("hw chassis info collection failed: %w", err)
	}

	return metrics, nil
}

func (collector *hwCollector) collectPsuInfo(metrics *[]prometheus.Metric, psuKeys []string, psuData map[string]map[string]string) error {
	for _, psuKey := range psuKeys {
		availableStatus := 0.0
		operationalStatus := 0.0

		parts := strings.SplitN(psuKey, "|", 2)
		if len(parts) != 2 {
			continue
		}

		// key is "PSU_INFO|PSU 1" up to 202305, "PSU_INFO|PSU1" from 202511
		psuId := strings.TrimSpace(strings.TrimPrefix(parts[1], "PSU"))

		data := psuData[psuKey]
		serial := data["serial"]
		modelName := data["name"]
		model := data["model"]

		*metrics = append(*metrics, prometheus.MustNewConstMetric(
			collector.hwPsuInfo, prometheus.GaugeValue, 1, psuId, serial, modelName, model,
		))

		if strings.ToLower(data["status"]) == "true" {
			operationalStatus = 1.0
		}
		*metrics = append(*metrics, prometheus.MustNewConstMetric(
			collector.hwPsuOperationalStatus, prometheus.GaugeValue, operationalStatus, psuId,
		))

		if strings.ToLower(data["presence"]) == "true" {
			availableStatus = 1.0
		}
		*metrics = append(*metrics, prometheus.MustNewConstMetric(
			collector.hwPsuAvailableStatus, prometheus.GaugeValue, availableStatus, psuId,
		))

		// voltage, amperage and temperature metrics are appended only if values can be parsed
		if inVolts, err := parseFloat(data["input_voltage"]); err == nil {
			*metrics = append(*metrics, prometheus.MustNewConstMetric(
				collector.hwPsuInputVoltageVolts, prometheus.GaugeValue, inVolts, psuId,
			))
		}

		if inAmperes, err := parseFloat(data["input_current"]); err == nil {
			*metrics = append(*metrics, prometheus.MustNewConstMetric(
				collector.hwPsuInputCurrentAmperes, prometheus.GaugeValue, inAmperes, psuId,
			))
		}

		if outVolts, err := parseFloat(data["voltage"]); err == nil {
			*metrics = append(*metrics, prometheus.MustNewConstMetric(
				collector.hwPsuOutputVoltageVolts, prometheus.GaugeValue, outVolts, psuId,
			))
		}

		if outAmperes, err := parseFloat(data["current"]); err == nil {
			*metrics = append(*metrics, prometheus.MustNewConstMetric(
				collector.hwPsuOutputCurrentAmperes, prometheus.GaugeValue, outAmperes, psuId,
			))
		}

		if temp, err := parseFloat(data["temp"]); err == nil {
			*metrics = append(*metrics, prometheus.MustNewConstMetric(
				collector.hwPsuTemperatureCelsius, prometheus.GaugeValue, temp, psuId,
			))
		}
	}

	return nil
}

func (collector *hwCollector) collectFanInfo(metrics *[]prometheus.Metric, fanKeys []string, fanData map[string]map[string]string) error {
	for _, fanKey := range fanKeys {
		// initialize default values
		availableStatus := 0.0
		operationalStatus := 0.0
		fanSlot := "0"

		parts := strings.SplitN(fanKey, "|", 2)
		if len(parts) != 2 {
			continue
		}
		fanName := parts[1]

		// try to parse fan slot and name from redis key
		if fanKeyRegex.MatchString(fanKey) {
			fanSlot = fanKeyRegex.FindStringSubmatch(fanKey)[1]
			fanName = fanKeyRegex.FindStringSubmatch(fanKey)[3]
		}

		data := fanData[fanKey]

		// try to find fan slot name from data
		if value, ok := data["drawer_name"]; ok {
			if value != "N/A" {
				fanSlot = value
			}
		}

		if strings.ToLower(data["status"]) == "true" {
			operationalStatus = 1.0
		}
		*metrics = append(*metrics, prometheus.MustNewConstMetric(
			collector.hwFanOperationalStatus, prometheus.GaugeValue, operationalStatus, fanName, fanSlot,
		))

		if strings.ToLower(data["presence"]) == "true" {
			availableStatus = 1.0
		}
		*metrics = append(*metrics, prometheus.MustNewConstMetric(
			collector.hwFanAvailableStatus, prometheus.GaugeValue, availableStatus, fanName, fanSlot,
		))

		if fanRpm, err := parseFloat(data["speed"]); err == nil {
			*metrics = append(*metrics, prometheus.MustNewConstMetric(
				collector.hwFanRpm, prometheus.GaugeValue, fanRpm, fanName, fanSlot,
			))
		}
	}

	return nil
}

func (collector *hwCollector) collectChassisInfo(metrics *[]prometheus.Metric, chassisKeys []string, chassisData map[string]map[string]string) error {
	for _, chassisKey := range chassisKeys {
		parts := strings.SplitN(chassisKey, "|", 2)
		if len(parts) != 2 {
			continue
		}

		data := chassisData[chassisKey]

		*metrics = append(*metrics, prometheus.MustNewConstMetric(
			collector.hwChassisInfo, prometheus.GaugeValue, 1, parts[1], data["psu_num"], data["serial"], data["model"],
		))
	}

	return nil
}
