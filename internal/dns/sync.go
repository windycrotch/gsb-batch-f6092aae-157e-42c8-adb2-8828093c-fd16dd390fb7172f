package dns

import (
	"context"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Tarow/dockdns/internal/config"
	"github.com/Tarow/dockdns/internal/constants"
)

// RecordKey uniquely identifies one record (zone + name + type) that a sync
// round is responsible for. A round never plans the same key twice, so each
// domain/type pair is written at most once per round.
type RecordKey struct {
	Zone string
	Name string
	Type string
}

func (k RecordKey) String() string {
	return k.Zone + "|" + k.Name + "|" + k.Type
}

// SyncState describes the outcome of the most recent (or currently running)
// sync round in a form that is safe to expose to the Web UI and tests.
type SyncState string

const (
	StateIdle        SyncState = "idle"
	StateRunning     SyncState = "running"
	StateSucceeded   SyncState = "success"
	StatePartial     SyncState = "partial"
	StateFailed      SyncState = "failed"
	StateInterrupted SyncState = "interrupted"
)

// FailureInfo is a single record/phase failure inside a round.
type FailureInfo struct {
	Zone  string `json:"zone"`
	Name  string `json:"name"`
	Type  string `json:"type"`
	Phase string `json:"phase"`
	Error string `json:"error"`
}

// RoundReport is the convergent result of one sync round. It is the primary
// state axis the Web UI and retry logic build on.
type RoundReport struct {
	Round       uint64        `json:"round"`
	StartedAt   time.Time     `json:"startedAt"`
	FinishedAt  time.Time     `json:"finishedAt"`
	Duration    time.Duration `json:"duration"`
	State       SyncState     `json:"state"`
	Interrupted bool          `json:"interrupted"`

	DomainCount int `json:"domainCount"`
	TargetCount int `json:"targetCount"`

	Created   int `json:"created"`
	Updated   int `json:"updated"`
	Unchanged int `json:"unchanged"`

	// SwitchDeleted counts contradictory-type records removed while switching
	// a name between CNAME and A/AAAA mode.
	SwitchDeleted int `json:"switchDeleted"`
	// Purged counts unknown records removed by the gated purge phase.
	Purged int `json:"purged"`

	// Succeeded is the number of desired records that converged this round
	// (already equal, created or updated).
	Succeeded int `json:"succeeded"`
	// Failed is the number of record/phase operations that failed this round.
	Failed int `json:"failed"`
	// Retried counts targets that were still pending from the previous round
	// and were attempted again.
	Retried int `json:"retried"`

	Failures    []FailureInfo `json:"failures,omitempty"`
	ZoneReports []ZoneReport  `json:"zoneReports,omitempty"`
}

// ZoneReport aggregates the per-zone outcome of a round.
type ZoneReport struct {
	Zone          string `json:"zone"`
	Domains       int    `json:"domains"`
	Targets       int    `json:"targets"`
	Created       int    `json:"created"`
	Updated       int    `json:"updated"`
	Unchanged     int    `json:"unchanged"`
	SwitchDeleted int    `json:"switchDeleted"`
	Purged        int    `json:"purged"`
	Succeeded     int    `json:"succeeded"`
	Failed        int    `json:"failed"`
}

// SyncStatus is the concurrency-safe snapshot rendered by the Web UI and
// served as JSON by the API.
type SyncStatus struct {
	Running    bool       `json:"running"`
	State      SyncState  `json:"state"`
	Round      uint64     `json:"round"`
	StartedAt  *time.Time `json:"startedAt,omitempty"`
	FinishedAt *time.Time `json:"finishedAt,omitempty"`
	LastUpdate time.Time  `json:"lastUpdate"`
	DurationMS int64      `json:"durationMs"`

	DomainCount int `json:"domainCount"`
	Total       int `json:"total"`
	Succeeded   int `json:"succeeded"`
	Failed      int `json:"failed"`

	Created   int `json:"created"`
	Updated   int `json:"updated"`
	Unchanged int `json:"unchanged"`

	SwitchDeleted int `json:"switchDeleted"`
	Purged        int `json:"purged"`
	Retried       int `json:"retried"`

	Failures []FailureInfo `json:"failures,omitempty"`
}

// handlerState holds all mutable round state behind a single RWMutex. The
// runMu additionally serializes whole rounds so overlapping triggers (debounce
// + interval + direct callers) can never write the same record concurrently.
type handlerState struct {
	mu         sync.RWMutex
	runMu      sync.Mutex
	roundSeq   uint64
	status     SyncStatus
	lastReport *RoundReport
	// pending keys from the latest round that did not converge. They are used
	// for retry accounting; every round reconciles the full desired set anyway
	// (idempotent Get/List comparison), so a timed-out Create that actually
	// landed is observed as equal and never created twice.
	pending map[string]FailureInfo
	domains config.Domains
}

// ensureState lazily initializes the mutable round state so a Handler built
// via a struct literal (rather than NewHandler) is also usable.
func (h *Handler) ensureState() *handlerState {
	if h.state == nil {
		h.state = &handlerState{
			status:  SyncStatus{State: StateIdle},
			pending: map[string]FailureInfo{},
		}
	}
	return h.state
}

// Status returns a copy of the current sync status.
func (h *Handler) Status() SyncStatus {
	st := h.ensureState()
	st.mu.RLock()
	defer st.mu.RUnlock()
	return st.status
}

// LastReport returns a defensive copy of the most recent round report, or nil
// before the first round has finished.
func (h *Handler) LastReport() *RoundReport {
	st := h.ensureState()
	st.mu.RLock()
	defer st.mu.RUnlock()
	if st.lastReport == nil {
		return nil
	}
	cp := *st.lastReport
	cp.Failures = append([]FailureInfo(nil), st.lastReport.Failures...)
	cp.ZoneReports = append([]ZoneReport(nil), st.lastReport.ZoneReports...)
	return &cp
}

// SnapshotLatestDomains returns a copy of the domains the latest round
// reconciled, safe to render while a new round is running.
func (h *Handler) SnapshotLatestDomains() config.Domains {
	st := h.ensureState()
	st.mu.RLock()
	defer st.mu.RUnlock()
	if st.domains == nil {
		return config.Domains{}
	}
	out := make(config.Domains, len(st.domains))
	copy(out, st.domains)
	return out
}

// Run preserves the historical entry point used by main and existing callers.
// It runs a full convergence round with a background context and never returns
// an error: per-record failures are captured in the RoundReport/status so one
// bad record cannot abort the rest of the round.
func (h *Handler) Run() error {
	h.RunContext(context.Background())
	return nil
}

// RunContext executes one convergent sync round. The round stops cooperatively
// when ctx is canceled (for example on SIGINT/SIGTERM); already completed work
// is counted in the returned report and logged by the caller.
func (h *Handler) RunContext(ctx context.Context) *RoundReport {
	if ctx == nil {
		ctx = context.Background()
	}

	st := h.ensureState()

	st.runMu.Lock()
	defer st.runMu.Unlock()

	st.mu.Lock()
	st.roundSeq++
	round := st.roundSeq
	started := time.Now()
	pendingKeys := make(map[string]struct{}, len(st.pending))
	for key := range st.pending {
		pendingKeys[key] = struct{}{}
	}
	startedPtr := started
	st.status = SyncStatus{
		Running:   true,
		State:     StateRunning,
		Round:     round,
		StartedAt: &startedPtr,
	}
	st.mu.Unlock()

	report := &RoundReport{
		Round:     round,
		StartedAt: started,
		State:     StateRunning,
	}

	// publish final status + statistics exactly once, even on panic-ish paths
	// (provider implementations are expected to return errors, not panic).
	defer func() {
		finished := time.Now()
		report.FinishedAt = finished
		report.Duration = finished.Sub(started)

		switch {
		case report.Interrupted || ctx.Err() != nil:
			report.Interrupted = true
			report.State = StateInterrupted
		case report.Failed > 0:
			report.State = StatePartial
		default:
			report.State = StateSucceeded
		}

		// Rebuild the pending set from this round's failures so the next round
		// can report retries. Zone-level failures use a wildcard key.
		pending := make(map[string]FailureInfo, len(report.Failures))
		for _, f := range report.Failures {
			key := RecordKey{Zone: f.Zone, Name: f.Name, Type: f.Type}.String()
			if f.Name == "" && f.Type == "" {
				key = f.Zone + "|*|*"
			}
			pending[key] = f
		}

		st.mu.Lock()
		st.lastReport = report
		st.pending = pending
		st.status = reportToStatus(report)
		// Keep the exported legacy fields populated for callers/tests that read
		// them directly after Run returns.
		h.LastUpdate = finished
		h.LatestDomains = st.domains
		st.mu.Unlock()

		// Always emit the completed statistics for the round. This is the
		// evidence the termination path relies on: when a signal cancels the
		// round, the interrupted report (with counts of finished work) is
		// logged before RunContext returns.
		slog.Info("sync round finished",
			"round", report.Round,
			"state", report.State,
			"interrupted", report.Interrupted,
			"domains", report.DomainCount,
			"targets", report.TargetCount,
			"succeeded", report.Succeeded,
			"failed", report.Failed,
			"created", report.Created,
			"updated", report.Updated,
			"unchanged", report.Unchanged,
			"switchDeleted", report.SwitchDeleted,
			"purged", report.Purged,
			"retried", report.Retried,
			"durationMs", report.Duration.Milliseconds(),
		)
		for _, f := range report.Failures {
			slog.Error("sync round record failure",
				"round", report.Round, "zone", f.Zone, "name", f.Name,
				"type", f.Type, "phase", f.Phase, "error", f.Error)
		}
	}()

	allDomains, err := h.collectDomains(ctx)
	if err != nil {
		// collectDomains already degrades docker/IP failures to warnings; a
		// hard error here means configuration could not be assembled.
		report.Failed++
		report.Failures = append(report.Failures, FailureInfo{Phase: "collect", Error: err.Error()})
		return report
	}

	st.mu.Lock()
	st.domains = allDomains
	st.mu.Unlock()

	report.DomainCount = len(allDomains)

	zoneNames := make([]string, 0, len(h.Providers))
	for zone := range h.Providers {
		zoneNames = append(zoneNames, zone)
	}
	sort.Strings(zoneNames)

	for _, zone := range zoneNames {
		if ctx.Err() != nil {
			report.Interrupted = true
			break
		}

		provider := h.Providers[zone]
		zoneDomains := filterDomains(allDomains, zone)

		zr := h.syncZone(ctx, zone, provider, zoneDomains, pendingKeys, report)
		report.ZoneReports = append(report.ZoneReports, zr)
	}

	return report
}

func reportToStatus(r *RoundReport) SyncStatus {
	finished := r.FinishedAt
	return SyncStatus{
		Running:       false,
		State:         r.State,
		Round:         r.Round,
		StartedAt:     &r.StartedAt,
		FinishedAt:    &finished,
		LastUpdate:    r.FinishedAt,
		DurationMS:    r.Duration.Milliseconds(),
		DomainCount:   r.DomainCount,
		Total:         r.TargetCount,
		Succeeded:     r.Succeeded,
		Failed:        r.Failed,
		Created:       r.Created,
		Updated:       r.Updated,
		Unchanged:     r.Unchanged,
		SwitchDeleted: r.SwitchDeleted,
		Purged:        r.Purged,
		Retried:       r.Retried,
		Failures:      append([]FailureInfo(nil), r.Failures...),
	}
}

// plannedTarget is one deduplicated desired record for a round.
type plannedTarget struct {
	Key    RecordKey
	Domain config.DomainRecord
	Record Record
}

// buildPlan turns the zone's domains into a deduplicated, mode-correct target
// list. The CNAME vs A/AAAA choice is exclusive per name: a CNAME configured
// for a name suppresses both address record types for that name.
func buildPlan(zone string, domains []config.DomainRecord, dnsCfg config.DNS) ([]plannedTarget, map[string][]plannedTarget, []string) {
	var targets []plannedTarget
	byName := make(map[string][]plannedTarget)
	var names []string

	seenName := make(map[string]bool)
	seenKey := make(map[RecordKey]bool)

	for _, domain := range domains {
		name := normalizeName(domain.Name)
		if name == "" {
			continue
		}
		if !seenName[name] {
			seenName[name] = true
			names = append(names, name)
		}

		types := desiredTypes(domain, dnsCfg)
		for _, recordType := range types {
			key := RecordKey{Zone: zone, Name: name, Type: recordType}
			if seenKey[key] {
				// Duplicate domain entry (e.g. same label from two containers or
				// a repeated comma-separated name): write this key at most once.
				continue
			}
			seenKey[key] = true

			normalized := domain
			normalized.Name = name
			rec := createRecord(normalized, recordType)
			pt := plannedTarget{Key: key, Domain: normalized, Record: rec}
			targets = append(targets, pt)
			byName[name] = append(byName[name], pt)
		}
	}

	return targets, byName, names
}

// desiredTypes returns the record types a domain wants this round, enforcing
// the CNAME/A+AAAA mutual-exclusion rule.
func desiredTypes(domain config.DomainRecord, dnsCfg config.DNS) []string {
	if strings.TrimSpace(domain.CName) != "" {
		return []string{constants.RecordTypeCNAME}
	}
	var types []string
	if dnsCfg.EnableIP4 && strings.TrimSpace(domain.IP4) != "" {
		types = append(types, constants.RecordTypeA)
	}
	if dnsCfg.EnableIP6 && strings.TrimSpace(domain.IP6) != "" {
		types = append(types, constants.RecordTypeAAAA)
	}
	return types
}

// normalizeName trims whitespace and a single trailing dot so comparisons
// against provider record names are stable. Writes always use the trimmed
// configuration name without a trailing dot.
func normalizeName(name string) string {
	name = strings.TrimSpace(name)
	name = strings.TrimSuffix(name, ".")
	return strings.TrimSpace(name)
}

func nameKey(name string) string {
	return strings.ToLower(normalizeName(name))
}

func indexRecords(zone string, records []Record) map[RecordKey]Record {
	idx := make(map[RecordKey]Record, len(records))
	for _, rec := range records {
		key := RecordKey{Zone: zone, Name: normalizeName(rec.Name), Type: rec.Type}
		idx[key] = rec
	}
	return idx
}
