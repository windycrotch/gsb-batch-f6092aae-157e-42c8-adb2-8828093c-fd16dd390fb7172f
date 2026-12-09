package rules

import (
	"sync/atomic"
	"testing"
)

// TestPublishedHookFiresOnlyOnNewVersions verifies the reconciliation hook is
// invoked exactly when a distinct snapshot is published, not on unchanged or
// failed reloads.
func TestPublishedHookFiresOnlyOnNewVersions(t *testing.T) {
	fl := &fakeLoader{rules: baseRules(ModeBlacklist, "app", `error`)}
	st := NewStore(fl)

	var hooks atomic.Int64
	var lastVersion atomic.Uint64
	st.SetPublishedHook(func(s *Snapshot) {
		hooks.Add(1)
		lastVersion.Store(s.Version)
	})

	if err := st.Reload(); err != nil {
		t.Fatal(err)
	}
	if hooks.Load() != 1 {
		t.Fatalf("expected 1 hook after first publish, got %d", hooks.Load())
	}

	// Unchanged reload: no new publish, hook must not fire.
	if err := st.Reload(); err != nil {
		t.Fatal(err)
	}
	if hooks.Load() != 1 {
		t.Fatalf("unchanged reload must not fire hook, got %d", hooks.Load())
	}

	// Changed rules: hook fires with the new version.
	fl.rules = baseRules(ModeWhitelist, "app2", `fatal`)
	if err := st.Reload(); err != nil {
		t.Fatal(err)
	}
	if hooks.Load() != 2 {
		t.Fatalf("expected 2 hooks after second publish, got %d", hooks.Load())
	}
	if lastVersion.Load() != st.Current().Version {
		t.Fatal("hook received a different snapshot version than the store")
	}

	// Failed reload: hook must not fire and current snapshot stays.
	vBefore := st.Current().Version
	fl.err = errSentinel
	if err := st.Reload(); err == nil {
		t.Fatal("expected reload error")
	}
	if hooks.Load() != 2 {
		t.Fatal("failed reload must not fire the hook")
	}
	if st.Current().Version != vBefore {
		t.Fatal("failed reload changed the published version")
	}
}
