package scanner

import (
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ilyxenc/rattle/internal/rules"
	"github.com/ilyxenc/rattle/internal/telegram"
)

// batchSize groups decisions per timing sample so platforms with coarse clock
// granularity (Windows ~1ms) still resolve sub-microsecond per-op latency.
const batchSize = 1000

// percentile returns the p-th percentile (0..100) using nearest-rank.
func percentile(ds []time.Duration, p float64) time.Duration {
	cp := append([]time.Duration(nil), ds...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	if len(cp) == 0 {
		return 0
	}
	rank := int(float64(len(cp))*p/100.0 + 0.999999)
	if rank < 1 {
		rank = 1
	}
	if rank > len(cp) {
		rank = len(cp)
	}
	return cp[rank-1]
}

// TestHotPathP95Under20ms verifies the steady-state per-log decision latency
// SLO: P95 from read to decision must be below 20ms.
func TestHotPathP95Under20ms(t *testing.T) {
	st := newTestStore(t, errorRules(rules.ModeBlacklist))
	eng := NewEngine(st)
	eng.notify = func(telegram.Notification) {}

	c := sampleContainer()
	line := "2026-12-09T10:00:00Z ERROR request failed while serving traffic"

	const batches = 200
	perOp := make([]time.Duration, 0, batches)
	for b := 0; b < batches; b++ {
		start := time.Now()
		for i := 0; i < batchSize; i++ {
			eng.Process(c, line)
		}
		elapsed := time.Since(start)
		perOp = append(perOp, elapsed/batchSize)
	}

	p95 := percentile(perOp, 95)
	t.Logf("quiet per-decision P95=%v (across %d batches of %d)", p95, batches, batchSize)
	if p95 >= 20*time.Millisecond {
		t.Fatalf("per-decision P95 %v exceeds 20ms SLO", p95)
	}
}

// TestHotPathP95DuringReload verifies that continuous rule hot-reloading does
// not degrade per-decision P95 beyond 2x the quiet baseline (and stays well
// under 20ms). The read path takes one atomic pointer load, so it must not be
// blocked by the reload's write-side lock.
func TestHotPathP95DuringReload(t *testing.T) {
	loader := &staticLoader{rules: errorRules(rules.ModeBlacklist)}
	st := rules.NewStore(loader)
	if err := st.Reload(); err != nil {
		t.Fatal(err)
	}
	eng := NewEngine(st)
	eng.notify = func(telegram.Notification) {}

	c := sampleContainer()
	line := "2026-12-09T10:00:00Z ERROR request failed while serving traffic"

	measure := func(batches int) []time.Duration {
		out := make([]time.Duration, 0, batches)
		for b := 0; b < batches; b++ {
			start := time.Now()
			for i := 0; i < batchSize; i++ {
				eng.Process(c, line)
			}
			out = append(out, time.Since(start)/batchSize)
		}
		return out
	}

	baseP95 := percentile(measure(200), 95)

	var stop atomic.Bool
	go func() {
		i := 0
		for !stop.Load() {
			mode := rules.ModeBlacklist
			if i%2 == 0 {
				mode = rules.ModeWhitelist
			}
			loader.rules = errorRules(mode)
			_ = st.Reload()
			i++
		}
	}()
	reloadP95 := percentile(measure(200), 95)
	stop.Store(true)

	t.Logf("quiet P95=%v  reload P95=%v", baseP95, reloadP95)

	if reloadP95 >= 20*time.Millisecond {
		t.Fatalf("reload per-decision P95 %v exceeds 20ms SLO", reloadP95)
	}
	// Reads are lock-free (one atomic pointer load); the reload must not more
	// than double the per-decision P95. A small absolute floor guards against
	// divide-by-noise when both values are sub-microsecond.
	allowed := 2 * baseP95
	if floor := 50 * time.Microsecond; allowed < floor {
		allowed = floor
	}
	if reloadP95 > allowed {
		t.Fatalf("reload degraded P95 beyond 2x: base=%v reload=%v allowed=%v",
			baseP95, reloadP95, allowed)
	}
}
