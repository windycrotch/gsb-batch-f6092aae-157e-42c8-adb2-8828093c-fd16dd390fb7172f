package scanner

import (
	"sync/atomic"
	"testing"

	"github.com/ilyxenc/rattle/internal/docker"
	"github.com/ilyxenc/rattle/internal/rules"
	"github.com/ilyxenc/rattle/internal/telegram"
)

// TestRuleChangeTakesEffectWithoutRestart models the operational scenario:
// a container is blacklisted (must stop alerting) and another whitelisted
// (must start alerting) solely by publishing a new snapshot while the same
// Engine keeps processing lines — no process restart, no mixed-version reads.
func TestRuleChangeTakesEffectWithoutRestart(t *testing.T) {
	loader := &staticLoader{}
	st := rules.NewStore(loader)
	eng := NewEngine(st)

	var alerts atomic.Int64
	eng.notify = func(telegram.Notification) { alerts.Add(1) }

	target := sampleContainer() // name "demo-svc"
	other := docker.ContainerInfo{
		ID: "999888777666", Name: "other-svc", Image: "other:latest", ShortID: "999888777666",
	}
	line := "boom error encountered"

	// v1: blacklist mode, no filters → both containers alert.
	loader.rules = errorRules(rules.ModeBlacklist)
	if err := st.Reload(); err != nil {
		t.Fatal(err)
	}
	eng.Process(target, line)
	eng.Process(other, line)
	if alerts.Load() != 2 {
		t.Fatalf("expected 2 alerts under open blacklist, got %d", alerts.Load())
	}

	// v2: blacklist "demo" → target goes silent immediately, other still alerts.
	loader.rules = errorRules(rules.ModeBlacklist, rules.RawContainerRow{
		Type: rules.TypeName, Value: "demo", Mode: rules.ModeBlacklist,
	})
	if err := st.Reload(); err != nil {
		t.Fatal(err)
	}
	eng.Process(target, line)
	eng.Process(other, line)
	if alerts.Load() != 3 {
		t.Fatalf("blacklisted target must stay silent; expected 3 total, got %d", alerts.Load())
	}

	// v3: switch to whitelist admitting only "other" → only other alerts.
	loader.rules = errorRules(rules.ModeWhitelist, rules.RawContainerRow{
		Type: rules.TypeName, Value: "other", Mode: rules.ModeWhitelist,
	})
	if err := st.Reload(); err != nil {
		t.Fatal(err)
	}
	eng.Process(target, line) // excluded by whitelist
	eng.Process(other, line)  // admitted
	if alerts.Load() != 4 {
		t.Fatalf("whitelist must admit only other; expected 4 total, got %d", alerts.Load())
	}

	// The final live version must be exactly the last published one.
	if got := st.Current().Mode; got != rules.ModeWhitelist {
		t.Fatalf("final mode = %q, want whitelist", got)
	}
	if st.Health().Version != st.Current().Version {
		t.Fatal("health version diverged from live snapshot")
	}
}
