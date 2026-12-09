package scanner

import (
	"sync/atomic"
	"testing"

	"github.com/ilyxenc/rattle/internal/rules"
	"github.com/ilyxenc/rattle/internal/telegram"
)

func BenchmarkEngineProcess(b *testing.B) {
	raw := rules.RawRules{
		Mode: rules.ModeBlacklist,
		Containers: []rules.RawContainerRow{
			{Type: rules.TypeName, Value: "other", Mode: rules.ModeBlacklist},
		},
		Logs: []rules.RawLogRule{
			{Pattern: `(?i)\berror\b`, MatchType: rules.MatchTypeInclude, EventType: "error"},
			{Pattern: `noise`, MatchType: rules.MatchTypeExclude, EventType: ""},
		},
	}
	st := newTestStore(b, raw)
	eng := NewEngine(st)
	// Keep notifications out of the measured path.
	eng.notify = func(telegram.Notification) {}

	c := sampleContainer()
	line := "2026 something error happened while serving request"

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		eng.Process(c, line)
	}
}

// BenchmarkEngineProcessDuringReload measures the hot path while another
// goroutine continuously swaps snapshots. The reload must not take a lock on
// the read path, so per-op cost should stay within ~2x of the quiet benchmark.
func BenchmarkEngineProcessDuringReload(b *testing.B) {
	loader := &staticLoader{rules: errorRules(rules.ModeBlacklist)}
	st := rules.NewStore(loader)
	if err := st.Reload(); err != nil {
		b.Fatal(err)
	}
	eng := NewEngine(st)
	eng.notify = func(telegram.Notification) {}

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
	defer stop.Store(true)

	c := sampleContainer()
	line := "2026 something error happened while serving request"

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		eng.Process(c, line)
	}
}
