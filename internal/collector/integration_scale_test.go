package collector

import (
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

const (
	scalePorts  = 200
	scaleQueues = 10
)

func buildScaleData(reader *fakeReader, seed int64) {
	rng := rand.New(rand.NewSource(seed))

	reader.seed("COUNTERS_DB", "COUNTERS_PORT_NAME_MAP", map[string]string{})
	reader.seed("COUNTERS_DB", "COUNTERS_QUEUE_NAME_MAP", map[string]string{})

	portMap := map[string]string{}
	queueMap := map[string]string{}

	for p := 0; p < scalePorts; p++ {
		port := fmt.Sprintf("Ethernet%d", p)
		oid := fmt.Sprintf("oid:0x%x", 1000+p)
		portMap[port] = oid

		reader.seed("COUNTERS_DB", "COUNTERS:"+oid, map[string]string{
			"SAI_PORT_STAT_IF_IN_OCTETS":          fmt.Sprintf("%d", rng.Intn(1_000_000)),
			"SAI_PORT_STAT_IF_OUT_OCTETS":         fmt.Sprintf("%d", rng.Intn(1_000_000)),
			"SAI_PORT_STAT_IF_IN_ERRORS":          "0",
			"SAI_PORT_STAT_IF_IN_DISCARDS":        "0",
			"SAI_PORT_STAT_IN_DROPPED_PKTS":       "0",
			"SAI_PORT_STAT_PAUSE_RX_PKTS":         "0",
			"SAI_PORT_STAT_IF_OUT_ERRORS":         "0",
			"SAI_PORT_STAT_IF_OUT_DISCARDS":       "0",
			"SAI_PORT_STAT_PAUSE_TX_PKTS":         "0",
			"SAI_PORT_STAT_IF_IN_UCAST_PKTS":      "10",
			"SAI_PORT_STAT_IF_IN_BROADCAST_PKTS":  "1",
			"SAI_PORT_STAT_IF_IN_MULTICAST_PKTS":  "1",
			"SAI_PORT_STAT_IF_OUT_UCAST_PKTS":     "10",
			"SAI_PORT_STAT_IF_OUT_BROADCAST_PKTS": "1",
			"SAI_PORT_STAT_IF_OUT_MULTICAST_PKTS": "1",
		})

		reader.seed("CONFIG_DB", "PORT|"+port, map[string]string{
			"alias":       port,
			"index":       fmt.Sprintf("%d", p),
			"description": "evaluation port",
			"mtu":         "9100",
			"speed":       "100",
		})

		reader.seed("APPL_DB", "PORT_TABLE:"+port, map[string]string{
			"admin_status": "up",
			"oper_status":  "up",
		})

		for q := 0; q < scaleQueues; q++ {
			queue := fmt.Sprintf("%s:%d", port, q)
			queueOid := fmt.Sprintf("%s-q%d", oid, q)
			queueMap[queue] = queueOid

			reader.seed("COUNTERS_DB", "COUNTERS:"+queueOid, map[string]string{
				"SAI_QUEUE_STAT_PACKETS":                fmt.Sprintf("%d", rng.Intn(1000)),
				"SAI_QUEUE_STAT_BYTES":                  fmt.Sprintf("%d", rng.Intn(1000)),
				"SAI_QUEUE_STAT_DROPPED_PACKETS":        "0",
				"SAI_QUEUE_STAT_DROPPED_BYTES":          "0",
				"SAI_QUEUE_STAT_SHARED_WATERMARK_BYTES": "0",
			})

			for _, wm := range []string{"USER", "PERSISTENT", "PERIODIC"} {
				reader.seed("COUNTERS_DB", fmt.Sprintf("%s_WATERMARKS:%s", wm, queueOid), map[string]string{
					"SAI_QUEUE_STAT_SHARED_WATERMARK_BYTES": "0",
				})
			}
		}
	}

	// Re-seed the maps with their full contents.
	reader.mu.Lock()
	reader.data["COUNTERS_DB"]["COUNTERS_PORT_NAME_MAP"] = portMap
	reader.data["COUNTERS_DB"]["COUNTERS_QUEUE_NAME_MAP"] = queueMap
	reader.mu.Unlock()

	reader.seed("COUNTERS_DB", "CRM:STATS", map[string]string{
		"crm_stats_ipv4_route_used":      "1",
		"crm_stats_ipv4_route_available": "100",
	})
	reader.seed("COUNTERS_DB", "CRM:ACL_STATS:INGRESS:PORT", map[string]string{
		"crm_stats_acl_table_used":      "1",
		"crm_stats_acl_table_available": "10",
	})

	reader.seed("STATE_DB", "PSU_INFO|PSU 1", map[string]string{
		"serial": "SN1", "name": "PSU1", "model": "M1",
		"status": "true", "presence": "true",
		"input_voltage": "233.2", "input_current": "0.3",
		"voltage": "12.4", "current": "5.0", "temp": "40",
	})
	reader.seed("STATE_DB", "FAN_INFO|PSU1 Fan", map[string]string{
		"status": "true", "presence": "true", "speed": "5000",
	})
	reader.seed("STATE_DB", "CHASSIS_INFO|chassis 1", map[string]string{
		"psu_num": "2", "serial": "CS", "model": "CM",
	})

	for p := 0; p < scalePorts; p += 10 {
		port := fmt.Sprintf("Ethernet%d", p)
		reader.seed("STATE_DB", "TRANSCEIVER_DOM_SENSOR|"+port, map[string]string{
			"temperature": "45", "voltage": "3.3", "rx1power": "-2.0", "tx1power": "-1.0",
		})
	}
}

// snapshot captures everything a collector exposes in one scrape.
type snapshot struct {
	data    map[string]float64 // fq name + labels -> value
	success float64
}

func takeSnapshot(t *testing.T, collector prometheus.Collector) snapshot {
	t.Helper()

	registry := prometheus.NewRegistry()
	if err := registry.Register(collector); err != nil {
		t.Fatalf("register failed: %v", err)
	}

	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather failed: %v", err)
	}

	result := snapshot{data: map[string]float64{}}
	for _, family := range families {
		name := family.GetName()

		if name == collectorSuccessName(collector) {
			result.success = family.Metric[0].GetGauge().GetValue()
			continue
		}

		// scrape_duration_seconds is always present; it is scrape metadata, not
		// collected device data, so it is excluded from the staleness check.
		if name == collectorDurationName(collector) {
			continue
		}

		for _, metric := range family.Metric {
			key := name + labelsOf(metric)
			if metric.GetGauge() != nil {
				result.data[key] = metric.GetGauge().GetValue()
			} else if metric.GetCounter() != nil {
				result.data[key] = metric.GetCounter().GetValue()
			}
		}
	}

	return result
}

func labelsOf(metric *dto.Metric) string {
	key := ""
	for _, label := range metric.Label {
		key += fmt.Sprintf("{%s=%q}", label.GetName(), label.GetValue())
	}
	return key
}

func collectorSuccessName(collector prometheus.Collector) string {
	switch collector.(type) {
	case *interfaceCollector:
		return "sonic_interface_collector_success"
	case *hwCollector:
		return "sonic_hw_collector_success"
	case *crmCollector:
		return "sonic_crm_collector_success"
	case *queueCollector:
		return "sonic_queue_collector_success"
	}
	return ""
}

func collectorDurationName(collector prometheus.Collector) string {
	switch collector.(type) {
	case *interfaceCollector:
		return "sonic_interface_scrape_duration_seconds"
	case *hwCollector:
		return "sonic_hw_scrape_duration_seconds"
	case *crmCollector:
		return "sonic_crm_scrape_duration_seconds"
	case *queueCollector:
		return "sonic_queue_scrape_duration_seconds"
	}
	return ""
}

func TestAchievedScale(t *testing.T) {
	reader := newFakeReader()
	buildScaleData(reader, 42)

	ports := reader.data["COUNTERS_DB"]["COUNTERS_PORT_NAME_MAP"]
	queues := reader.data["COUNTERS_DB"]["COUNTERS_QUEUE_NAME_MAP"]

	if len(ports) != scalePorts {
		t.Fatalf("expected %d ports, got %d", scalePorts, len(ports))
	}
	if len(queues) != scalePorts*scaleQueues {
		t.Fatalf("expected %d queues, got %d", scalePorts*scaleQueues, len(queues))
	}
}

// newCollectors builds all four collectors against reader.
func newCollectors(reader *fakeReader) (prometheus.Collector, prometheus.Collector, prometheus.Collector, prometheus.Collector) {
	redisClientProvider = func() (redisReader, error) { return reader, nil }

	logger := testLogger()

	return NewInterfaceCollector(logger), NewHwCollector(logger), NewCrmCollector(logger), NewQueueCollector(logger)
}

// TestCollectorFailureIsolation is the core acceptance scenario: one collector
// fails to read Redis while the other three still produce their full metric
// sets, and the failed one reports success=0 with no data.
func TestCollectorFailureIsolation(t *testing.T) {
	reader := newFakeReader()
	buildScaleData(reader, 42)

	defer func(original func() (redisReader, error)) {
		redisClientProvider = original
	}(redisClientProvider)

	ic, hc, cc, qc := newCollectors(reader)

	healthy := map[string]snapshot{
		"interface": takeSnapshot(t, ic),
		"hw":        takeSnapshot(t, hc),
		"crm":       takeSnapshot(t, cc),
		"queue":     takeSnapshot(t, qc),
	}
	for name, snap := range healthy {
		if snap.success != 1 {
			t.Fatalf("%s collector should succeed before the outage", name)
		}
		if len(snap.data) == 0 {
			t.Fatalf("%s collector produced no data before the outage", name)
		}
	}

	// Break only the interface collector: its port-name map read fails.
	reader.failOn("COUNTERS_DB", "COUNTERS_PORT_NAME_MAP", "redis is unreachable")
	ageAll(ic, hc, cc, qc)

	brokenInterface := takeSnapshot(t, ic)
	if brokenInterface.success != 0 {
		t.Fatalf("failed interface collector must expose success=0, got %v", brokenInterface.success)
	}
	if len(brokenInterface.data) != 0 {
		t.Fatalf("failed interface collector must not expose stale data, got %d metrics", len(brokenInterface.data))
	}

	// The other collectors are unaffected.
	for name, collector := range map[string]prometheus.Collector{"hw": hc, "crm": cc, "queue": qc} {
		snap := takeSnapshot(t, collector)
		if snap.success != 1 {
			t.Fatalf("%s collector must keep working while interface fails", name)
		}
		if diff := diffSnapshots(healthy[name], snap); diff != "" {
			t.Fatalf("%s collector output changed during interface failure:\n%s", name, diff)
		}
	}
}

func TestInterfaceCollectorRecoversWithNewData(t *testing.T) {
	reader := newFakeReader()
	buildScaleData(reader, 42)

	defer func(original func() (redisReader, error)) {
		redisClientProvider = original
	}(redisClientProvider)

	ic, _, _, _ := newCollectors(reader)

	before := takeSnapshot(t, ic)
	if before.success != 1 {
		t.Fatal("expected initial success")
	}

	reader.failOn("COUNTERS_DB", "COUNTERS_PORT_NAME_MAP", "redis is unreachable")
	ageAll(ic)

	failed := takeSnapshot(t, ic)
	if failed.success != 0 || len(failed.data) != 0 {
		t.Fatalf("failed scrape must report success=0 and no data, got success=%v data=%d", failed.success, len(failed.data))
	}

	// Recovery: new counters are written, TTL would still be in force but the
	// failure must have invalidated the cache.
	reader.recoverAll()
	changed := map[string]string{
		"SAI_PORT_STAT_IF_IN_OCTETS": "987654321",
	}
	reader.data["COUNTERS_DB"]["COUNTERS:oid:0x3e8"] = merge(
		reader.data["COUNTERS_DB"]["COUNTERS:oid:0x3e8"], changed)

	after := takeSnapshot(t, ic)
	if after.success != 1 {
		t.Fatal("collector must recover on the next scrape")
	}
	if len(after.data) == 0 {
		t.Fatal("recovered collector exposed no data")
	}

	key := `sonic_interface_receive_bytes_total{device="Ethernet0"}`
	if after.data[key] != 987654321 {
		t.Fatalf("expected post-recovery value at %s, got %v (stale data survived)", key, after.data[key])
	}
}

func TestQueueCollectorFailureIsolation(t *testing.T) {
	reader := newFakeReader()
	buildScaleData(reader, 7)

	defer func(original func() (redisReader, error)) {
		redisClientProvider = original
	}(redisClientProvider)

	ic, hc, cc, qc := newCollectors(reader)

	healthyInterface := takeSnapshot(t, ic)
	healthyHw := takeSnapshot(t, hc)
	healthyCrm := takeSnapshot(t, cc)
	if takeSnapshot(t, qc).success != 1 {
		t.Fatal("queue collector should start healthy")
	}

	// Break queue reads only.
	reader.failOn("COUNTERS_DB", "COUNTERS_QUEUE_NAME_MAP", "redis is unreachable")
	ageAll(ic, hc, cc, qc)

	snap := takeSnapshot(t, qc)
	if snap.success != 0 || len(snap.data) != 0 {
		t.Fatalf("failed queue collector must report success=0 and no data, got success=%v data=%d", snap.success, len(snap.data))
	}

	healthy := map[string]snapshot{
		"interface": healthyInterface,
		"hw":        healthyHw,
		"crm":       healthyCrm,
	}

	for name, collector := range map[string]prometheus.Collector{"interface": ic, "hw": hc, "crm": cc} {
		if got := takeSnapshot(t, collector); diffSnapshots(healthy[name], got) != "" {
			t.Fatalf("%s collector changed during queue failure:\n%s", name, diffSnapshots(healthy[name], got))
		}
	}
}

// ageAll forces the next scrape of every collector past its TTL without
// sleeping or lowering the production default.
func ageAll(collectors ...prometheus.Collector) {
	for _, collector := range collectors {
		switch typed := collector.(type) {
		case *interfaceCollector:
			ageCache(typed.scraper, time.Hour)
		case *hwCollector:
			ageCache(typed.scraper, time.Hour)
		case *crmCollector:
			ageCache(typed.scraper, time.Hour)
		case *queueCollector:
			ageCache(typed.scraper, time.Hour)
		}
	}
}

func diffSnapshots(expected, actual snapshot) string {
	var diff string
	for key, value := range expected.data {
		if actual.data[key] != value {
			diff += fmt.Sprintf("  %s: expected %v got %v\n", key, value, actual.data[key])
		}
	}
	for key := range actual.data {
		if _, ok := expected.data[key]; !ok {
			diff += fmt.Sprintf("  unexpected %s\n", key)
		}
	}
	return diff
}

func merge(base, changes map[string]string) map[string]string {
	result := make(map[string]string, len(base)+len(changes))
	for key, value := range base {
		result[key] = value
	}
	for key, value := range changes {
		result[key] = value
	}
	return result
}
