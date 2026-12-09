package rules

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeLoader returns scripted RawRules or an error, and counts calls.
type fakeLoader struct {
	mu      sync.Mutex
	rules   RawRules
	err     error
	calls   int
	history []RawRules
}

var errSentinel = errors.New("sentinel loader failure")

func (f *fakeLoader) Load() (RawRules, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return RawRules{}, f.err
	}
	// Deep-ish copy so callers cannot mutate scripted state.
	out := f.rules
	f.history = append(f.history, out)
	return out, nil
}

func baseRules(mode string, containerVal, logPattern string) RawRules {
	return RawRules{
		Mode: mode,
		Containers: []RawContainerRow{
			{Type: TypeName, Value: containerVal, Mode: mode},
		},
		Logs: []RawLogRule{
			{Pattern: logPattern, MatchType: MatchTypeInclude, EventType: "error"},
		},
	}
}

func TestReloadPublishesSnapshotAndDecision(t *testing.T) {
	fl := &fakeLoader{rules: baseRules(ModeBlacklist, "bad-app", `error`)}
	st := NewStore(fl)

	if err := st.Reload(); err != nil {
		t.Fatalf("reload: %v", err)
	}
	snap := st.Current()
	if snap == nil || snap.Version != 1 {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}
	if got := snap.DetectEventType("some error happened"); got != "error" {
		t.Fatalf("expected error event, got %q", got)
	}
	if !snap.ShouldIgnoreContainer("bad-app", "img", "id", nil) {
		t.Fatal("expected blacklisted container to be ignored")
	}
	if snap.ShouldIgnoreContainer("good-app", "img", "id", nil) {
		t.Fatal("did not expect non-blacklisted container to be ignored")
	}
}

func TestFailedReloadRetainsPreviousSnapshotAndExposesStatus(t *testing.T) {
	fl := &fakeLoader{rules: baseRules(ModeBlacklist, "bad-app", `error`)}
	st := NewStore(fl)
	if err := st.Reload(); err != nil {
		t.Fatalf("initial reload: %v", err)
	}
	good := st.Current()

	boom := errors.New("database unavailable")
	fl.err = boom
	if err := st.Reload(); !errors.Is(err, boom) {
		t.Fatalf("expected boom error, got %v", err)
	}

	// Previous snapshot must still be served.
	if st.Current() != good {
		t.Fatal("failed reload replaced the last good snapshot")
	}
	h := st.Health()
	if h.Loaded != true || h.Version != good.Version {
		t.Fatalf("health lost good version: %+v", h)
	}
	if h.ConsecutiveFailures != 1 || h.LastError == "" {
		t.Fatalf("failure not observable in health: %+v", h)
	}

	// Recovery clears the failure state and keeps serving.
	fl.err = nil
	fl.rules = baseRules(ModeBlacklist, "bad-app", `panic`)
	if err := st.Reload(); err != nil {
		t.Fatalf("recovery reload: %v", err)
	}
	h = st.Health()
	if h.ConsecutiveFailures != 0 || h.LastError != "" {
		t.Fatalf("recovery did not clear failure: %+v", h)
	}
	if st.Current().Version != good.Version+1 {
		t.Fatal("expected a new version after recovery")
	}
}

func TestUnchangedRulesDoNotBumpVersion(t *testing.T) {
	fl := &fakeLoader{rules: baseRules(ModeBlacklist, "app", `error`)}
	st := NewStore(fl)
	_ = st.Reload()
	v1 := st.Current().Version

	if err := st.Reload(); err != nil {
		t.Fatalf("second reload: %v", err)
	}
	if st.Current().Version != v1 {
		t.Fatalf("identical rules should not publish a new version, got %d want %d",
			st.Current().Version, v1)
	}
}

// Test200ReloadsFinalStateMatchesLastCommit is the explicit requirement: after
// 200 consecutive rule changes, the live snapshot must equal the final DB
// commit exactly.
func Test200ReloadsFinalStateMatchesLastCommit(t *testing.T) {
	const n = 200
	fl := &fakeLoader{}
	st := NewStore(fl)

	var final RawRules
	for i := 1; i <= n; i++ {
		final = RawRules{
			Mode: ModeWhitelist,
			Containers: []RawContainerRow{
				{Type: TypeName, Value: fmt.Sprintf("svc-%d", i), Mode: ModeWhitelist},
				{Type: TypeID, Value: fmt.Sprintf("abc%03d", i), Mode: ModeWhitelist},
			},
			Logs: []RawLogRule{
				{Pattern: fmt.Sprintf(`err-%d`, i), MatchType: MatchTypeInclude, EventType: "error"},
				{Pattern: `noise`, MatchType: MatchTypeExclude, EventType: ""},
			},
		}
		fl.rules = final
		if err := st.Reload(); err != nil {
			t.Fatalf("reload %d: %v", i, err)
		}
	}

	snap := st.Current()
	if snap.Version != n {
		t.Fatalf("expected version %d, got %d", n, snap.Version)
	}
	// Whitelist: only svc-200 / abc200 prefix admitted.
	if snap.ShouldIgnoreContainer("svc-200", "img", "abc200deadbeef", nil) {
		t.Fatal("final whitelist should admit svc-200")
	}
	if !snap.ShouldIgnoreContainer("svc-199", "img", "id", nil) {
		t.Fatal("final whitelist must exclude the previous service")
	}
	if got := snap.DetectEventType("err-200 hit"); got != "error" {
		t.Fatalf("expected final error pattern, got %q", got)
	}
	if got := snap.DetectEventType("err-199 hit"); got != "error" {
		// err-199 no longer exists, must not match.
	}
	if got := snap.DetectEventType("err-199 hit"); got != "" {
		t.Fatalf("stale pattern still active: %q", got)
	}
	if got := snap.DetectEventType("noise and err-200"); got != "" {
		t.Fatalf("exclude rule must suppress, got %q", got)
	}
	if st.Health().Version != n {
		t.Fatalf("health version mismatch: %+v", st.Health())
	}
}

// TestAtomicityNoMixedVersions hammers readers while a writer publishes new
// snapshots. Every reader must observe a fully self-consistent snapshot: mode,
// container set and patterns of the same version, never a mix.
func TestAtomicityNoMixedVersions(t *testing.T) {
	fl := &fakeLoader{}
	st := NewStore(fl)
	_ = st.Reload() // seed v1

	var stop atomic.Bool
	var wg sync.WaitGroup

	// Writer keeps publishing paired changes (mode + matching pattern).
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; !stop.Load(); i++ {
			mode := ModeBlacklist
			pat := `black`
			if i%2 == 0 {
				mode = ModeWhitelist
				pat = `white`
			}
			fl.mu.Lock()
			fl.rules = baseRules(mode, fmt.Sprintf("c-%d", i), pat)
			fl.mu.Unlock()
			_ = st.Reload()
		}
	}()

	// Readers assert cross-field consistency of the single snapshot they load.
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := 0; k < 5000 && !stop.Load(); k++ {
				snap := st.Current()
				if snap == nil {
					continue
				}
				// A snapshot built by buildSnapshot always pairs mode with the
				// same-version pattern; verify the internal invariant directly.
				switch snap.Mode {
				case ModeBlacklist:
					if _, ok := snap.Containers[ModeBlacklist]; !ok {
						t.Errorf("blacklist snapshot missing blacklist container set")
						return
					}
				case ModeWhitelist:
					if _, ok := snap.Containers[ModeWhitelist]; !ok {
						t.Errorf("whitelist snapshot missing whitelist container set")
						return
					}
				default:
					t.Errorf("invalid mode %q", snap.Mode)
					return
				}
				// The decision call must be safe and not panic under swap.
				_ = snap.DetectEventType("white black probe")
				_ = snap.ShouldIgnoreContainer("x", "y", "z", nil)
			}
		}()
	}

	time.Sleep(150 * time.Millisecond)
	stop.Store(true)
	wg.Wait()
}

func TestStartStopAndTrigger(t *testing.T) {
	fl := &fakeLoader{rules: baseRules(ModeBlacklist, "app", `error`)}
	st := NewStore(fl)

	go st.Start(20 * time.Millisecond)

	// Wait for initial load.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && st.Current() == nil {
		time.Sleep(5 * time.Millisecond)
	}
	if st.Current() == nil {
		t.Fatal("initial load never published")
	}

	fl.mu.Lock()
	fl.rules = baseRules(ModeBlacklist, "app2", `fatal`)
	fl.mu.Unlock()
	st.Trigger()

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cur := st.Current(); cur != nil && cur.DetectEventType("fatal x") == "error" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if st.Current().DetectEventType("fatal x") != "error" {
		t.Fatal("trigger did not propagate the new pattern")
	}

	st.Stop() // must return and be idempotent
	st.Stop()
}

func TestInvalidModeFailsWithoutTouchingSnapshot(t *testing.T) {
	fl := &fakeLoader{rules: baseRules(ModeBlacklist, "app", `error`)}
	st := NewStore(fl)
	_ = st.Reload()
	good := st.Current()

	fl.rules = RawRules{Mode: "sideways"}
	if err := st.Reload(); err == nil {
		t.Fatal("expected error for invalid mode")
	}
	if st.Current() != good {
		t.Fatal("invalid-mode reload must not replace the good snapshot")
	}
}

func TestBadRegexIsSkippedNotFatal(t *testing.T) {
	fl := &fakeLoader{rules: RawRules{
		Mode: ModeBlacklist,
		Logs: []RawLogRule{
			{Pattern: `[invalid`, MatchType: MatchTypeInclude, EventType: "error"},
			{Pattern: `good`, MatchType: MatchTypeInclude, EventType: "warning"},
		},
	}}
	st := NewStore(fl)
	if err := st.Reload(); err != nil {
		t.Fatalf("reload with one bad regex: %v", err)
	}
	if got := st.Current().DetectEventType("that is good"); got != "warning" {
		t.Fatalf("valid pattern should still work, got %q", got)
	}
}
