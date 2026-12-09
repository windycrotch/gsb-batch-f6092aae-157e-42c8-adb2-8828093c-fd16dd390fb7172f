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

type packetSize string

type interfaceCollector struct {
	interfaceInfo                    *prometheus.Desc
	interfaceMtu                     *prometheus.Desc
	interfaceSpeed                   *prometheus.Desc
	interfaceAdminStatus             *prometheus.Desc
	interfaceOperationslStatus       *prometheus.Desc
	interfaceTransceiverTemperature  *prometheus.Desc
	interfaceTransceiverVoltage      *prometheus.Desc
	interfaceOpticTransmitPower      *prometheus.Desc
	interfaceTransmitEthernetPackets *prometheus.Desc
	interfaceTransmitPackets         *prometheus.Desc
	interfaceTransmitBytes           *prometheus.Desc
	interfaceTransmitErrs            *prometheus.Desc
	interfaceOpticReceivePower       *prometheus.Desc
	interfaceReceiveEthernetPackets  *prometheus.Desc
	interfaceReceivePackets          *prometheus.Desc
	interfaceReceivedBytes           *prometheus.Desc
	interfaceReceiveErrs             *prometheus.Desc
	scrapeDuration                   *prometheus.Desc
	scrapeCollectorSuccess           *prometheus.Desc
	scraper                          *scraper
}

func NewInterfaceCollector(logger log.Logger) *interfaceCollector {
	const (
		namespace = "sonic"
		subsystem = "interface"
	)

	collector := &interfaceCollector{
		interfaceInfo: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "info"),
			"Non-numeric data about interface, value is always 1", []string{"device", "alias", "index", "description"}, nil),
		interfaceMtu: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "mtu_bytes"),
			"Network device property: mtu_bytes", []string{"device"}, nil),
		interfaceSpeed: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "speed_bytes"),
			"Network device property: speed_bytes", []string{"device"}, nil),
		interfaceAdminStatus: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "admin_status"),
			"Network device administrative status: 0(DOWN), 1(UP)", []string{"device"}, nil),
		interfaceOperationslStatus: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "operational_status"),
			"Network device operational status:  0(DOWN), 1(UP)", []string{"device"}, nil),
		interfaceTransceiverTemperature: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "transceiver_temperature_celsius"),
			"Network device transceiver temperature (celsius)", []string{"device"}, nil),
		interfaceTransceiverVoltage: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "transceiver_voltage"),
			"Network device transceiver voltage", []string{"device"}, nil),
		interfaceOpticTransmitPower: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "optic_transmit_power_dbm"),
			"Network device transceiver voltage", []string{"device", "unit"}, nil),
		interfaceTransmitEthernetPackets: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "transmit_ethernet_packets_total"),
			"Number of ethernet packets transmitted on an interface", []string{"device", "size"}, nil),
		interfaceTransmitPackets: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "transmit_packets_total"),
			"Number of packets transmitted on an interface", []string{"device", "method"}, nil),
		interfaceTransmitErrs: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "transmit_errs_total"),
			"Number of transmit errs on an interface", []string{"device", "type"}, nil),
		interfaceTransmitBytes: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "transmit_bytes_total"),
			"Number of bytes transmitted on an interface", []string{"device"}, nil),
		interfaceOpticReceivePower: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "optic_receive_power_dbm"),
			"Network device transceiver voltage", []string{"device", "unit"}, nil),
		interfaceReceiveEthernetPackets: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "receive_ethernet_packets_total"),
			"Number of ethernet packets received on an interface", []string{"device", "size"}, nil),
		interfaceReceivePackets: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "receive_packets_total"),
			"Number of packets received on an interface", []string{"device", "method"}, nil),
		interfaceReceiveErrs: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "receive_errs_total"),
			"Number of receive errs on an interface", []string{"device", "type"}, nil),
		interfaceReceivedBytes: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "receive_bytes_total"),
			"Number of bytes received on an interface", []string{"device"}, nil),
		scrapeDuration: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "scrape_duration_seconds"),
			"Time it took for prometheus to scrape sonic interface metrics", nil, nil),
		scrapeCollectorSuccess: prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, "collector_success"),
			"Whether interface collector succeeded", nil, nil),
	}

	collector.scraper = newScraper(subsystem, logger, collector.scrapeDuration, collector.scrapeCollectorSuccess, collector.scrapeMetrics)

	return collector
}

// cacheState lets the gather cache reuse work while this collector's cache is
// still valid.
func (collector *interfaceCollector) cacheState() (uint64, time.Time) {
	return collector.scraper.cacheState()
}

func (collector *interfaceCollector) Collect(ch chan<- prometheus.Metric) {
	collector.scraper.Collect(ch)
}

func (collector *interfaceCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- collector.interfaceInfo
	ch <- collector.interfaceMtu
	ch <- collector.interfaceSpeed
	ch <- collector.interfaceAdminStatus
	ch <- collector.interfaceOperationslStatus
	ch <- collector.interfaceTransceiverTemperature
	ch <- collector.interfaceTransceiverVoltage
	ch <- collector.interfaceOpticTransmitPower
	ch <- collector.interfaceTransmitEthernetPackets
	ch <- collector.interfaceTransmitPackets
	ch <- collector.interfaceTransmitErrs
	ch <- collector.interfaceTransmitBytes
	ch <- collector.interfaceOpticReceivePower
	ch <- collector.interfaceReceiveEthernetPackets
	ch <- collector.interfaceReceivePackets
	ch <- collector.interfaceReceiveErrs
	ch <- collector.interfaceReceivedBytes
	ch <- collector.scrapeDuration
	ch <- collector.scrapeCollectorSuccess
}

// scrapeMetrics reads every interface related key with a small fixed number of
// pipelined round trips and returns the complete metric set. On any Redis error
// it returns a nil set so the caller never publishes a partial scrape.
func (collector *interfaceCollector) scrapeMetrics(ctx context.Context, redisClient redisReader) ([]prometheus.Metric, error) {
	ports, err := redisClient.HgetAllFromDb(ctx, "COUNTERS_DB", "COUNTERS_PORT_NAME_MAP")
	if err != nil {
		return nil, fmt.Errorf("redis read failed: %w", err)
	}

	if len(ports) == 0 {
		return nil, nil
	}

	portNames := make([]string, 0, len(ports))
	counterKeys := make([]string, 0, len(ports))
	configKeys := make([]string, 0, len(ports))
	operationKeys := make([]string, 0, len(ports))

	for port := range ports {
		portNames = append(portNames, port)
		counterKeys = append(counterKeys, fmt.Sprintf("COUNTERS:%s", ports[port]))
		operationKeys = append(operationKeys, fmt.Sprintf("PORT_TABLE:%s", port))
		configKeys = append(configKeys, interfaceConfigKey(port))
	}

	counters, err := redisClient.HgetAllManyFromDb(ctx, "COUNTERS_DB", counterKeys)
	if err != nil {
		return nil, fmt.Errorf("interface counters collection failed: %w", err)
	}

	config, err := redisClient.HgetAllManyFromDb(ctx, "CONFIG_DB", configKeys)
	if err != nil {
		return nil, fmt.Errorf("interface config collection failed: %w", err)
	}

	operation, err := redisClient.HgetAllManyFromDb(ctx, "APPL_DB", operationKeys)
	if err != nil {
		return nil, fmt.Errorf("interface operation collection failed: %w", err)
	}

	transceivers, err := collector.readTransceiverData(ctx, redisClient)
	if err != nil {
		return nil, err
	}

	metrics := make([]prometheus.Metric, 0, len(portNames)*60)

	for _, port := range portNames {
		counterKey := fmt.Sprintf("COUNTERS:%s", ports[port])

		if err := collector.collectInterfaceCounters(&metrics, port, counters[counterKey]); err != nil {
			return nil, fmt.Errorf("interface counters collection failed: %w", err)
		}

		if err := collector.collectInterfaceInfo(&metrics, port, config[interfaceConfigKey(port)], operation[fmt.Sprintf("PORT_TABLE:%s", port)]); err != nil {
			return nil, fmt.Errorf("interface info collection failed: %w", err)
		}
	}

	if err := collector.collectInterfaceOpticalInfo(&metrics, transceivers); err != nil {
		return nil, fmt.Errorf("interface optical info collection failed: %w", err)
	}

	return metrics, nil
}

func interfaceConfigKey(interfaceName string) string {
	if strings.HasPrefix(interfaceName, "Ethernet") {
		return fmt.Sprintf("PORT|%s", interfaceName)
	}

	return fmt.Sprintf("PORTCHANNEL|%s", interfaceName)
}

// readTransceiverData fetches all transceiver sensor hashes with a single SCAN
// plus pipelined HGETALLs.
func (collector *interfaceCollector) readTransceiverData(ctx context.Context, redisClient redisReader) (map[string]map[string]string, error) {
	keys, err := redisClient.ScanKeysFromDb(ctx, "STATE_DB", "TRANSCEIVER_DOM_SENSOR|*")
	if err != nil {
		return nil, fmt.Errorf("transceiver key scan failed: %w", err)
	}

	if len(keys) == 0 {
		return nil, nil
	}

	data, err := redisClient.HgetAllManyFromDb(ctx, "STATE_DB", keys)
	if err != nil {
		return nil, fmt.Errorf("transceiver data collection failed: %w", err)
	}

	return data, nil
}

func (collector *interfaceCollector) collectInterfaceCounters(metrics *[]prometheus.Metric, interfaceName string, counters map[string]string) error {
	if err := collector.collectInterfaceByteCounters(metrics, interfaceName, counters); err != nil {
		return err
	}

	if err := collector.collectInterfaceErrCounters(metrics, interfaceName, counters); err != nil {
		return err
	}

	if err := collector.collectInterfacePacketCounters(metrics, interfaceName, counters); err != nil {
		return err
	}

	return collector.collectInterfacePacketSizeCounters(metrics, interfaceName, counters)
}

func (collector *interfaceCollector) collectInterfaceInfo(metrics *[]prometheus.Metric, interfaceName string, config, operation map[string]string) error {
	if err := collector.collectInterfaceConfigInfo(metrics, interfaceName, config); err != nil {
		return err
	}

	return collector.collectInterfaceOperationInfo(metrics, interfaceName, operation)
}

func (collector *interfaceCollector) collectInterfaceConfigInfo(metrics *[]prometheus.Metric, interfaceName string, info map[string]string) error {
	description, ok := info["description"]
	if !ok {
		description = ""
	}

	mtu, err := parseFloat(info["mtu"])
	if err != nil {
		return fmt.Errorf("value parse failed: %w", err)
	}

	speed, err := parseFloat(info["speed"])
	if err != nil {
		return fmt.Errorf("value parse failed: %w", err)
	}

	*metrics = append(*metrics, prometheus.MustNewConstMetric(
		collector.interfaceInfo, prometheus.GaugeValue, 1, interfaceName, info["alias"], info["index"], description,
	), prometheus.MustNewConstMetric(
		collector.interfaceMtu, prometheus.GaugeValue, mtu, interfaceName,
	), prometheus.MustNewConstMetric(
		collector.interfaceSpeed, prometheus.GaugeValue, speed*1000*1000/8, interfaceName,
	))

	return nil
}

func (collector *interfaceCollector) collectInterfaceOperationInfo(metrics *[]prometheus.Metric, interfaceName string, info map[string]string) error {
	var (
		adminStatus       float64 = 0
		operationalStatus float64 = 0
	)

	if info["admin_status"] == "up" {
		adminStatus = 1
	}

	if info["oper_status"] == "up" {
		operationalStatus = 1
	}

	*metrics = append(*metrics, prometheus.MustNewConstMetric(
		collector.interfaceAdminStatus, prometheus.GaugeValue, adminStatus, interfaceName,
	), prometheus.MustNewConstMetric(
		collector.interfaceOperationslStatus, prometheus.GaugeValue, operationalStatus, interfaceName,
	))

	return nil
}

func (collector *interfaceCollector) collectInterfaceOpticalInfo(metrics *[]prometheus.Metric, transceivers map[string]map[string]string) error {
	var (
		rxPowerRegex = regexp.MustCompile(`^rx(\d*)power$`)
		txPowerRegex = regexp.MustCompile(`^tx(\d*)power$`)
	)

	for transceiverKey, data := range transceivers {
		parts := strings.SplitN(transceiverKey, "|", 2)
		if len(parts) != 2 {
			continue
		}
		interfaceName := parts[1]

		for metric, value := range data {
			parsedValue, err := parseFloat(value)
			if err != nil {
				continue
			}

			switch name := metric; {
			case name == "temperature":
				*metrics = append(*metrics, prometheus.MustNewConstMetric(
					collector.interfaceTransceiverTemperature, prometheus.GaugeValue, parsedValue, interfaceName,
				))
			case name == "voltage":
				*metrics = append(*metrics, prometheus.MustNewConstMetric(
					collector.interfaceTransceiverVoltage, prometheus.GaugeValue, parsedValue, interfaceName,
				))
			case rxPowerRegex.MatchString(name):
				opticUnit := rxPowerRegex.FindStringSubmatch(name)[1]
				*metrics = append(*metrics, prometheus.MustNewConstMetric(
					collector.interfaceOpticReceivePower, prometheus.GaugeValue, parsedValue, interfaceName, opticUnit,
				))
			case txPowerRegex.MatchString(name):
				opticUnit := txPowerRegex.FindStringSubmatch(name)[1]
				*metrics = append(*metrics, prometheus.MustNewConstMetric(
					collector.interfaceOpticTransmitPower, prometheus.GaugeValue, parsedValue, interfaceName, opticUnit,
				))
			}
		}
	}

	return nil
}

func (collector *interfaceCollector) collectInterfaceByteCounters(metrics *[]prometheus.Metric, interfaceName string, counters map[string]string) error {
	const interfaceByteCountKey = "SAI_PORT_STAT_IF_%s_OCTETS"

	for _, direction := range []string{"in", "out"} {
		bytes, err := parseFloat(counters[fmt.Sprintf(interfaceByteCountKey, strings.ToUpper(direction))])
		if err != nil {
			return fmt.Errorf("value parse failed: %w", err)
		}

		switch direction {
		case "in":
			*metrics = append(*metrics, prometheus.MustNewConstMetric(
				collector.interfaceReceivedBytes, prometheus.CounterValue, bytes, interfaceName,
			))
		case "out":
			*metrics = append(*metrics, prometheus.MustNewConstMetric(
				collector.interfaceTransmitBytes, prometheus.CounterValue, bytes, interfaceName,
			))
		}
	}

	return nil
}

func (collector *interfaceCollector) collectInterfaceErrCounters(metrics *[]prometheus.Metric, interfaceName string, counters map[string]string) error {
	var interfaceErrorTypeMap = map[string]map[string]string{
		"in": {
			"error":   "SAI_PORT_STAT_IF_IN_ERRORS",
			"discard": "SAI_PORT_STAT_IF_IN_DISCARDS",
			"drop":    "SAI_PORT_STAT_IN_DROPPED_PKTS",
			"pause":   "SAI_PORT_STAT_PAUSE_RX_PKTS",
		},
		"out": {
			"error":   "SAI_PORT_STAT_IF_OUT_ERRORS",
			"discard": "SAI_PORT_STAT_IF_OUT_DISCARDS",
			"pause":   "SAI_PORT_STAT_PAUSE_TX_PKTS",
		},
	}

	for _, direction := range []string{"in", "out"} {
		for errType, key := range interfaceErrorTypeMap[direction] {
			packets, err := parseFloat(counters[key])
			if err != nil {
				return fmt.Errorf("value parse failed: %w", err)
			}

			switch direction {
			case "in":
				*metrics = append(*metrics, prometheus.MustNewConstMetric(
					collector.interfaceReceiveErrs, prometheus.CounterValue, packets, interfaceName, errType,
				))
			case "out":
				*metrics = append(*metrics, prometheus.MustNewConstMetric(
					collector.interfaceTransmitErrs, prometheus.CounterValue, packets, interfaceName, errType,
				))
			}
		}
	}

	return nil
}

func (collector *interfaceCollector) collectInterfacePacketCounters(metrics *[]prometheus.Metric, interfaceName string, counters map[string]string) error {
	const interfacePacketCountKey = "SAI_PORT_STAT_IF_%s_%s_PKTS"

	for _, direction := range []string{"in", "out"} {
		for _, method := range []string{"ucast", "broadcast", "multicast"} {
			packets, err := parseFloat(counters[fmt.Sprintf(interfacePacketCountKey, strings.ToUpper(direction), strings.ToUpper(method))])
			if err != nil {
				return fmt.Errorf("value parse failed: %w", err)
			}

			switch direction {
			case "in":
				*metrics = append(*metrics, prometheus.MustNewConstMetric(
					collector.interfaceReceivePackets, prometheus.CounterValue, packets, interfaceName, method,
				))
			case "out":
				*metrics = append(*metrics, prometheus.MustNewConstMetric(
					collector.interfaceTransmitPackets, prometheus.CounterValue, packets, interfaceName, method,
				))
			}
		}
	}

	return nil
}

func (p packetSize) format(direction string) string {
	direction = strings.ToUpper(direction)

	switch p {
	case "64":
		return fmt.Sprintf("SAI_PORT_STAT_ETHER_%s_PKTS_64_OCTETS", direction)
	case "127":
		return fmt.Sprintf("SAI_PORT_STAT_ETHER_%s_PKTS_65_TO_127_OCTETS", direction)
	case "255":
		return fmt.Sprintf("SAI_PORT_STAT_ETHER_%s_PKTS_128_TO_255_OCTETS", direction)
	case "511":
		return fmt.Sprintf("SAI_PORT_STAT_ETHER_%s_PKTS_256_TO_511_OCTETS", direction)
	case "1023":
		return fmt.Sprintf("SAI_PORT_STAT_ETHER_%s_PKTS_512_TO_1023_OCTETS", direction)
	case "1518":
		return fmt.Sprintf("SAI_PORT_STAT_ETHER_%s_PKTS_1024_TO_1518_OCTETS", direction)
	case "2047":
		return fmt.Sprintf("SAI_PORT_STAT_ETHER_%s_PKTS_1519_TO_2047_OCTETS", direction)
	case "4095":
		return fmt.Sprintf("SAI_PORT_STAT_ETHER_%s_PKTS_2048_TO_4095_OCTETS", direction)
	case "9216":
		return fmt.Sprintf("SAI_PORT_STAT_ETHER_%s_PKTS_4096_TO_9216_OCTETS", direction)
	case "16383":
		return fmt.Sprintf("SAI_PORT_STAT_ETHER_%s_PKTS_9217_TO_16383_OCTETS", direction)
	}

	return ""
}

func (collector *interfaceCollector) collectInterfacePacketSizeCounters(metrics *[]prometheus.Metric, interfaceName string, counters map[string]string) error {
	var sizes = []packetSize{"64", "127", "255", "511", "1023", "1518", "2047", "4095", "9216", "16383"}

	for _, direction := range []string{"in", "out"} {
		for _, size := range sizes {
			bytes, err := parseFloat(counters[size.format(direction)])
			if err != nil {
				return fmt.Errorf("value parse failed: %w", err)
			}

			switch direction {
			case "in":
				*metrics = append(*metrics, prometheus.MustNewConstMetric(
					collector.interfaceReceiveEthernetPackets, prometheus.CounterValue, bytes, interfaceName, string(size),
				))
			case "out":
				*metrics = append(*metrics, prometheus.MustNewConstMetric(
					collector.interfaceTransmitEthernetPackets, prometheus.CounterValue, bytes, interfaceName, string(size),
				))
			}
		}
	}

	return nil
}
