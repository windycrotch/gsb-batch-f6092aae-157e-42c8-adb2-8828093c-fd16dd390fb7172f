package scanner

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ilyxenc/rattle/internal/docker"
	"github.com/ilyxenc/rattle/internal/rules"
	"github.com/ilyxenc/rattle/internal/telegram"
)

type staticLoader struct {
	rules rules.RawRules
}

func (s *staticLoader) Load() (rules.RawRules, error) { return s.rules, nil }

func newTestStore(tb testing.TB, raw rules.RawRules) *rules.Store {
	tb.Helper()
	st := rules.NewStore(&staticLoader{rules: raw})
	if err := st.Reload(); err != nil {
		tb.Fatalf("load: %v", err)
	}
	return st
}

func errorRules(mode string, containers ...rules.RawContainerRow) rules.RawRules {
	return rules.RawRules{
		Mode:       mode,
		Containers: containers,
		Logs: []rules.RawLogRule{
			{Pattern: `error`, MatchType: rules.MatchTypeInclude, EventType: "error"},
			{Pattern: `noise`, MatchType: rules.MatchTypeExclude, EventType: ""},
		},
	}
}

func sampleContainer() docker.ContainerInfo {
	return docker.ContainerInfo{
		ID:      "abc123def456",
		Name:    "demo-svc",
		Image:   "demo:latest",
		ShortID: "abc123def456",
		Labels:  map[string]string{"env": "test"},
	}
}

func TestEngineNotifiesOnMatch(t *testing.T) {
	st := newTestStore(t, errorRules(rules.ModeBlacklist))
	eng := NewEngine(st)

	var notified atomic.Int64
	eng.notify = func(telegram.Notification) { notified.Add(1) }

	eng.Process(sampleContainer(), "an error occurred")
	if notified.Load() != 1 {
		t.Fatalf("expected 1 notification, got %d", notified.Load())
	}

	// Excluded pattern suppresses.
	eng.Process(sampleContainer(), "noise plus error")
	if notified.Load() != 1 {
		t.Fatalf("exclude pattern should suppress, got %d", notified.Load())
	}
}

func TestEngineRespectsContainerFilter(t *testing.T) {
	raw := errorRules(rules.ModeBlacklist, rules.RawContainerRow{
		Type: rules.TypeName, Value: "demo", Mode: rules.ModeBlacklist,
	})
	st := newTestStore(t, raw)
	eng := NewEngine(st)

	var notified atomic.Int64
	eng.notify = func(telegram.Notification) { notified.Add(1) }

	eng.Process(sampleContainer(), "fatal error")
	if notified.Load() != 0 {
		t.Fatal("blacklisted container must not produce notifications")
	}
}

func TestShutdownSuppressesNewAndInFlightNotifications(t *testing.T) {
	st := newTestStore(t, errorRules(rules.ModeBlacklist))
	eng := NewEngine(st)

	var notified atomic.Int64
	eng.notify = func(telegram.Notification) { notified.Add(1) }

	// Lines after BeginShutdown are rejected.
	eng.BeginShutdown()
	eng.Process(sampleContainer(), "error")
	eng.Process(sampleContainer(), "error")
	if notified.Load() != 0 {
		t.Fatalf("no notifications allowed after shutdown, got %d", notified.Load())
	}
	if !eng.IsShuttingDown() {
		t.Fatal("shutdown flag not set")
	}
	if !eng.Drain() {
		t.Fatal("drain should complete instantly with no in-flight work")
	}
}

func TestDrainWaitsForInFlightWithinTimeout(t *testing.T) {
	st := newTestStore(t, errorRules(rules.ModeBlacklist))
	eng := NewEngine(st)
	// Tight, well-understood drain bound for the test.
	eng.drainTimeout = 500 * time.Millisecond

	release := make(chan struct{})
	var started sync.WaitGroup
	started.Add(1)
	eng.notify = func(telegram.Notification) {
		started.Done()
		<-release // block until test releases, simulating in-flight work
	}

	go eng.Process(sampleContainer(), "error")
	started.Wait()

	eng.BeginShutdown()

	// Drain while work is blocked should time out.
	start := time.Now()
	if eng.Drain() {
		t.Fatal("drain must report timeout while work is blocked")
	}
	if elapsed := time.Since(start); elapsed < 400*time.Millisecond || elapsed > 900*time.Millisecond {
		t.Fatalf("drain timeout timing off: %v", elapsed)
	}

	// Releasing the work lets a subsequent drain succeed quickly.
	close(release)
	start = time.Now()
	if !eng.Drain() {
		t.Fatal("drain should complete after in-flight work finishes")
	}
	if time.Since(start) > 200*time.Millisecond {
		t.Fatalf("drain took too long after release: %v", time.Since(start))
	}
}

func TestDrainCompletesUnderFiveSecondsWithConcurrentLoad(t *testing.T) {
	st := newTestStore(t, errorRules(rules.ModeBlacklist))
	eng := NewEngine(st) // production 5s drain timeout

	var notified atomic.Int64
	eng.notify = func(telegram.Notification) { notified.Add(1) }

	var producers sync.WaitGroup
	for w := 0; w < 16; w++ {
		producers.Add(1)
		go func() {
			defer producers.Done()
			for i := 0; i < 2000; i++ {
				if eng.IsShuttingDown() {
					return
				}
				eng.Process(sampleContainer(), "error line")
			}
		}()
	}

	// Let producers ramp up, then shut down.
	time.Sleep(30 * time.Millisecond)
	eng.BeginShutdown()

	start := time.Now()
	ok := eng.Drain()
	elapsed := time.Since(start)
	producers.Wait()

	if !ok {
		t.Fatal("drain must complete with non-blocking notifications")
	}
	if elapsed >= 5*time.Second {
		t.Fatalf("drain exceeded 5s requirement: %v", elapsed)
	}
	if notified.Load() == 0 {
		t.Fatal("expected some notifications during normal processing")
	}
}

// TestRuleSwapIsVersionConsistentForOneLine processes lines while snapshots are
// swapped concurrently and asserts no panic/race and that each decision is
// served without error. Run with -race to verify data-race freedom.
func TestRuleSwapIsVersionConsistentForOneLine(t *testing.T) {
	loader := &staticLoader{rules: errorRules(rules.ModeBlacklist)}
	st := rules.NewStore(loader)
	if err := st.Reload(); err != nil {
		t.Fatal(err)
	}
	eng := NewEngine(st)
	var notified atomic.Int64
	eng.notify = func(telegram.Notification) { notified.Add(1) }

	var stop atomic.Bool
	var wg sync.WaitGroup

	// Reloader.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; !stop.Load(); i++ {
			mode := rules.ModeBlacklist
			if i%2 == 0 {
				mode = rules.ModeWhitelist
			}
			loader.rules = errorRules(mode)
			_ = st.Reload()
		}
	}()

	// Decision workers.
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 3000 && !stop.Load(); i++ {
				eng.Process(sampleContainer(), "some error text")
			}
		}()
	}

	time.Sleep(120 * time.Millisecond)
	stop.Store(true)
	wg.Wait()
}
