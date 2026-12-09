package rules

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// RawContainerRow is one container filter row as stored in the database.
type RawContainerRow struct {
	Type  string
	Value string
	Mode  string
}

// RawLogRule is one log matching row as stored in the database.
type RawLogRule struct {
	Pattern   string
	MatchType string
	EventType string
}

// RawRules is the complete set of rule rows read in one database transaction.
type RawRules struct {
	Mode       string
	Containers []RawContainerRow
	Logs       []RawLogRule
}

// Loader reads the full rule set from the persistence layer. Implementations
// must return all three groups from a consistent read so a reload never mixes
// rows from different commits.
type Loader interface {
	Load() (RawRules, error)
}

// Store publishes immutable Snapshots and tracks reload health.
//
// The zero value is not usable; construct with NewStore. All methods are safe
// for concurrent use. The read path (Current) performs a single atomic pointer
// load and never blocks on a reload.
type Store struct {
	loader Loader

	// current holds *Snapshot (nil until the first successful load).
	current atomic.Pointer[Snapshot]
	version atomic.Uint64

	// reloadMu serialises reload attempts: a manual trigger and a poll tick can
	// fire at the same time and must not build/publish concurrently. This lock
	// is only ever taken by the single-flight reload path, never by readers.
	reloadMu sync.Mutex

	statusMu  sync.RWMutex
	status    status
	triggerCh chan struct{}

	stopOnce sync.Once
	stopCh   chan struct{}
	doneCh   chan struct{}

	// onPublished, when set, is invoked after every reload that actually
	// published a new version (not on unchanged/failed reloads). It runs under
	// the reload lock's callee but must not block.
	onPublished func(*Snapshot)
}

// NewStore creates a Store backed by loader.
func NewStore(loader Loader) *Store {
	return &Store{
		loader:    loader,
		triggerCh: make(chan struct{}, 1),
		stopCh:    make(chan struct{}),
		doneCh:    make(chan struct{}),
	}
}

// SetPublishedHook registers a callback invoked with each newly published
// snapshot. The callback must be cheap and must not call back into the store in
// a way that deadlocks. Mainly used to reconcile running scanners.
func (st *Store) SetPublishedHook(fn func(*Snapshot)) {
	st.reloadMu.Lock()
	st.onPublished = fn
	st.reloadMu.Unlock()
}

// Current returns the published snapshot, or nil if no snapshot has been loaded
// yet. The returned pointer must be treated as read-only.
func (st *Store) Current() *Snapshot {
	return st.current.Load()
}

// Reload loads a full rule set and atomically publishes a new snapshot.
//
// On loader failure (or when the loaded data cannot produce any usable rules)
// the previously published snapshot is kept untouched and the failure is
// recorded in the status; the error is also returned. A reload that yields the
// same fingerprint as the current snapshot is a no-op publish (still counted as
// a successful reload).
func (st *Store) Reload() error {
	st.reloadMu.Lock()
	defer st.reloadMu.Unlock()

	if st.loader == nil {
		err := errNoLoader
		now := time.Now()
		st.statusMu.Lock()
		st.status.totalReloads++
		st.status.lastReloadAt = now
		st.status.lastError = err.Error()
		st.status.consecutiveFailures++
		st.statusMu.Unlock()
		return err
	}

	now := time.Now()
	raw, err := st.loader.Load()

	st.statusMu.Lock()
	st.status.totalReloads++
	st.status.lastReloadAt = now
	if err != nil {
		st.status.lastError = err.Error()
		st.status.consecutiveFailures++
		st.statusMu.Unlock()
		return err
	}

	snap, buildErr := buildSnapshot(raw, st.version.Load())
	if buildErr != nil {
		st.status.lastError = buildErr.Error()
		st.status.consecutiveFailures++
		st.statusMu.Unlock()
		return buildErr
	}

	if cur := st.current.Load(); cur != nil && cur.Fingerprint == snap.Fingerprint {
		// Rules unchanged: keep the existing snapshot/version, just refresh the
		// success markers.
		st.status.lastError = ""
		st.status.consecutiveFailures = 0
		st.status.lastSuccessAt = now
		st.statusMu.Unlock()
		return nil
	}

	snap.Version = st.version.Add(1)
	st.current.Store(snap)

	st.status.loaded = true
	st.status.version = snap.Version
	st.status.lastError = ""
	st.status.consecutiveFailures = 0
	st.status.lastSuccessAt = now
	hook := st.onPublished
	st.statusMu.Unlock()

	if hook != nil {
		hook(snap)
	}

	return nil
}

// Trigger requests an out-of-band reload (e.g. right after an API write). It is
// non-blocking: if a reload is already queued/running the request coalesces.
func (st *Store) Trigger() {
	select {
	case st.triggerCh <- struct{}{}:
	default:
	}
}

// Start runs the initial load and then keeps reloading on every poll interval
// or manual trigger until Stop. It blocks the calling goroutine until Stop.
//
// The initial load failure does not terminate the loop: the store stays empty
// (readers fail open) and keeps retrying, exposing the failure via Health.
func (st *Store) Start(pollInterval time.Duration) {
	defer close(st.doneCh)

	// Initial load. Errors are recorded; scanning must not be brought down.
	if err := st.Reload(); err != nil {
		reportReloadError(err)
	}

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-st.stopCh:
			return
		case <-ticker.C:
			if err := st.Reload(); err != nil {
				reportReloadError(err)
			}
		case <-st.triggerCh:
			if err := st.Reload(); err != nil {
				reportReloadError(err)
			}
		}
	}
}

// Stop halts the background polling loop and waits for it to finish. Safe to
// call multiple times.
func (st *Store) Stop() {
	st.stopOnce.Do(func() { close(st.stopCh) })
	<-st.doneCh
}

// Health returns an observable, serialisable view of the reload status.
func (st *Store) Health() Health {
	st.statusMu.RLock()
	defer st.statusMu.RUnlock()

	h := Health{
		Loaded:              st.status.loaded,
		Version:             st.status.version,
		LastError:           st.status.lastError,
		ConsecutiveFailures: st.status.consecutiveFailures,
		TotalReloads:        st.status.totalReloads,
	}
	if !st.status.lastReloadAt.IsZero() {
		h.LastReloadAt = st.status.lastReloadAt.UTC().Format(time.RFC3339Nano)
	}
	if !st.status.lastSuccessAt.IsZero() {
		h.LastSuccessAt = st.status.lastSuccessAt.UTC().Format(time.RFC3339Nano)
	}
	return h
}

// buildSnapshot turns one consistent raw read into an immutable Snapshot.
// Invalid regexes are skipped (with the caller's logger-free rule: they simply
// do not participate) rather than failing the whole reload, mirroring the
// previous behaviour. A completely unparseable state returns an error so the
// caller can retain the prior snapshot.
func buildSnapshot(raw RawRules, _ uint64) (*Snapshot, error) {
	mode := strings.ToLower(strings.TrimSpace(raw.Mode))
	if mode == "" {
		mode = ModeBlacklist
	}
	if mode != ModeBlacklist && mode != ModeWhitelist {
		return nil, fmt.Errorf("rules: unknown filtering mode %q", raw.Mode)
	}

	containers := map[string]ContainerRuleSet{
		ModeBlacklist: {},
		ModeWhitelist: {},
	}
	var fpParts []string
	fpParts = append(fpParts, "mode="+mode)

	for _, c := range raw.Containers {
		m := strings.ToLower(strings.TrimSpace(c.Mode))
		if m == "" {
			m = ModeBlacklist
		}
		t := strings.ToLower(strings.TrimSpace(c.Type))
		v := strings.ToLower(strings.TrimSpace(c.Value))
		if t == "" || v == "" {
			continue
		}
		if _, ok := containers[m]; !ok {
			containers[m] = ContainerRuleSet{}
		}
		containers[m][t] = append(containers[m][t], v)
		fpParts = append(fpParts, fmt.Sprintf("c|%s|%s|%s", m, t, v))
	}

	include := make(map[string][]*regexp.Regexp)
	var exclude []*regexp.Regexp

	for _, p := range raw.Logs {
		pattern := strings.TrimSpace(p.Pattern)
		if pattern == "" {
			continue
		}
		re, err := regexp.Compile(pattern)
		if err != nil {
			// Skip the single bad pattern but keep all other rules.
			fpParts = append(fpParts, fmt.Sprintf("bad|%s|%s|%s", p.MatchType, p.EventType, pattern))
			continue
		}
		if strings.EqualFold(strings.TrimSpace(p.MatchType), MatchTypeExclude) {
			exclude = append(exclude, re)
			fpParts = append(fpParts, "x|"+pattern)
			continue
		}
		et := strings.ToLower(strings.TrimSpace(p.EventType))
		include[et] = append(include[et], re)
		fpParts = append(fpParts, fmt.Sprintf("i|%s|%s", et, pattern))
	}

	return &Snapshot{
		Mode:            mode,
		Containers:      containers,
		IncludePatterns: include,
		ExcludePatterns: exclude,
		Fingerprint:     strings.Join(fpParts, "\n"),
	}, nil
}

// errNoLoader is returned when a store was created without a loader.
var errNoLoader = errors.New("rules: no loader configured")
