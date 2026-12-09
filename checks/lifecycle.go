package checks

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/robert-kisteleki/netiscope/util"
)

// Sentinel errors returned by the lifecycle manager. HTTP layers map these to
// recognizable status codes / response codes.
var (
	// ErrNoChecks is returned when the requested check list is empty.
	ErrNoChecks = errors.New("no checks selected")
	// ErrUnknownCheck is returned when the list contains a name the build does
	// not know how to execute.
	ErrUnknownCheck = errors.New("unknown check")
	// ErrRunAlreadyActive is returned when a start is requested while a run is
	// still live (running or winding down after stop).
	ErrRunAlreadyActive = errors.New("another check run is already active")
)

// RunState is the coarse lifecycle state of a Run.
type RunState int32

const (
	// StateRunning means the run was accepted and its emission gate is open.
	StateRunning RunState = 0
	// StateStopping means stop was requested: the emission gate is closed and
	// the check goroutines are winding down.
	StateStopping RunState = 1
)

// String returns the stable wire/API name of the state.
func (s RunState) String() string {
	switch s {
	case StateRunning:
		return "running"
	case StateStopping:
		return "stopping"
	default:
		return "unknown"
	}
}

// Run is one accepted "start" request. At most one Run exists in a Manager at
// any time. The Run owns the stop signal and the terminal done signal.
type Run struct {
	ID    uint64
	Names []string
	IPv4  bool
	IPv6  bool

	state     atomic.Int32 // RunState
	accepting atomic.Bool  // false once stop has been committed
	ctx       context.Context
	cancel    context.CancelFunc

	stopCh   chan struct{}
	stopOnce sync.Once
	doneCh   chan struct{}

	startedAt time.Time
}

// NewRun constructs a run. The context is canceled together with the stop
// signal so downstream operations that opt in can abort promptly.
func NewRun(id uint64, names []string, ipv4, ipv6 bool) *Run {
	ctx, cancel := context.WithCancel(context.Background())
	r := &Run{
		ID:        id,
		Names:     append([]string(nil), names...),
		IPv4:      ipv4,
		IPv6:      ipv6,
		ctx:       ctx,
		cancel:    cancel,
		stopCh:    make(chan struct{}),
		doneCh:    make(chan struct{}),
		startedAt: time.Now(),
	}
	r.state.Store(int32(StateRunning))
	r.accepting.Store(true)
	return r
}

// State returns the current lifecycle state.
func (r *Run) State() RunState { return RunState(r.state.Load()) }

// Accepting reports whether findings from this run must still be published.
// It flips to false atomically when stop is committed.
func (r *Run) Accepting() bool { return r.accepting.Load() }

// StopCh is closed once stop has been requested.
func (r *Run) StopCh() <-chan struct{} { return r.stopCh }

// Done is closed when the run pipeline has fully returned (all check
// goroutines have exited and cleanup completed).
func (r *Run) Done() <-chan struct{} { return r.doneCh }

// Context is canceled when stop is requested.
func (r *Run) Context() context.Context {
	// The canceled context is held via cancel(); reconstruct through a field
	// to keep the API simple.
	return r.ctx
}

// RequestStop commits the stop transition exactly once. It is non-blocking and
// does not wait for check goroutines to finish.
func (r *Run) RequestStop() {
	r.stopOnce.Do(func() {
		r.state.Store(int32(StateStopping))
		r.accepting.Store(false)
		r.cancel()
		close(r.stopCh)
	})
}

// RunFunc executes the actual check pipeline for a run. Tests may inject a
// synthetic implementation; production uses RunPipeline.
type RunFunc func(r *Run, names []string)

// RunManager serializes start/stop decisions and owns the single active run.
//
// The mutex is the linearization point for start vs. stop: whichever HTTP
// request acquires it first wins the lifecycle transition, so concurrent
// start/stop requests can never produce overlapping runs or contradictory
// intermediate states.
type RunManager struct {
	mu         sync.Mutex
	current    *Run
	currentPtr atomic.Pointer[Run]
	nextID     uint64

	// Hub fans results out to WebSocket subscribers.
	Hub *Hub

	// Version is the build version string reported in the admin START event.
	Version string

	// RunFn is the pipeline executor. Defaults to RunPipeline.
	RunFn RunFunc
}

// NewRunManager creates a manager with the given hub (a nil hub creates a new
// one).
func NewRunManager(hub *Hub) *RunManager {
	if hub == nil {
		hub = NewHub()
	}
	return &RunManager{Hub: hub}
}

// DefaultManager is the process-wide manager used by the GUI HTTP layer and by
// the centralized finding emission gate.
var DefaultManager = NewRunManager(NewHub())

// Current returns the active run, or nil when the manager is idle.
func (m *RunManager) Current() *Run { return m.currentPtr.Load() }

// RunActiveError reports that a start was rejected because a run is still
// live. It carries the active run so HTTP layers can report its identity
// without racing the manager slot.
type RunActiveError struct {
	Active *Run
}

func (e *RunActiveError) Error() string {
	return fmt.Sprintf("%s: run %d is still %s",
		ErrRunAlreadyActive, e.Active.ID, e.Active.State())
}

// Unwrap makes errors.Is(err, ErrRunAlreadyActive) work.
func (e *RunActiveError) Unwrap() error { return ErrRunAlreadyActive }

// Start validates the requested check names and, only when no run is active,
// launches a new run with IPv4/IPv6 enabled (the panel defaults). It returns
// *RunActiveError (wrapping ErrRunAlreadyActive) when a previous run has not
// fully ended.
func (m *RunManager) Start(names []string) (*Run, error) {
	return m.StartWithFamilies(names, true, true)
}

// StartWithFamilies is Start with explicit address-family selection taken from
// the start request. The selection is carried by the Run and applied inside
// the single run goroutine, avoiding concurrent writes to the util globals.
func (m *RunManager) StartWithFamilies(names []string, ipv4, ipv6 bool) (*Run, error) {
	if err := ValidateCheckNames(names); err != nil {
		return nil, err
	}

	m.mu.Lock()
	if m.current != nil {
		active := m.current
		m.mu.Unlock()
		return nil, &RunActiveError{Active: active}
	}
	m.nextID++
	r := NewRun(m.nextID, names, ipv4, ipv6)
	m.current = r
	m.currentPtr.Store(r)
	m.mu.Unlock()

	fn := m.RunFn
	if fn == nil {
		fn = func(r *Run, _ []string) { RunPipeline(m.Version, r) }
	}
	go m.execute(r, fn, names)
	return r, nil
}

// Stop requests stop of the active run and signals its checks. It always
// returns promptly: when idle it is a no-op returning nil; when a run is
// active it returns that run. Repeated calls are idempotent.
func (m *RunManager) Stop() *Run {
	m.mu.Lock()
	r := m.current
	m.mu.Unlock()

	if r == nil {
		return nil
	}
	r.RequestStop()
	stopActiveChecks()
	return r
}

// WaitIdle blocks until no run is active or the context is canceled. It is
// mainly useful for tests and local automation.
func (m *RunManager) WaitIdle(ctx context.Context) error {
	for {
		if m.Current() == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Millisecond):
		}
	}
}

// execute runs the pipeline and performs the terminal cleanup. The cleanup
// only clears the slot when it still owns the current run, so a stale run can
// never clear a newer run (which cannot exist while the slot is occupied, but
// the comparison keeps the invariant explicit).
func (m *RunManager) execute(r *Run, fn RunFunc, names []string) {
	defer close(r.doneCh)
	defer func() {
		m.mu.Lock()
		if m.current == r {
			m.current = nil
			m.currentPtr.Store(nil)
		}
		m.mu.Unlock()
	}()

	// A pipeline panic must not kill the process or leave the slot occupied:
	// report it as an admin finding through the normal gate when possible.
	defer func() {
		if rec := recover(); rec != nil {
			publishFinding(NewFinding("admin", LogLevelError, "RUN_PANIC",
				fmt.Sprintf("check run %d panicked: %v", r.ID, rec)))
		}
	}()

	fn(r, names)
}

// ValidateCheckNames enforces the boundary contract: a non-empty list of names
// that the factory can instantiate.
func ValidateCheckNames(names []string) error {
	if len(names) == 0 {
		return fmt.Errorf("%w: the checks list is empty", ErrNoChecks)
	}
	for _, name := range names {
		if name == "" {
			return fmt.Errorf("%w: empty check name", ErrUnknownCheck)
		}
		if _, ok := initializeCheckByName(name); !ok {
			return fmt.Errorf("%w: %q is not a known check", ErrUnknownCheck, name)
		}
	}
	return nil
}

// KnownCheckNames returns the names accepted by the check factory, in a stable
// order.
func KnownCheckNames() []string {
	return []string{
		"network_interfaces",
		"dns_local_resolvers",
		"dns_open_resolvers",
		"dns_root_servers",
		"port_filtering",
		"doh_providers",
		"ssh_host_keys",
		"path_mtu_http",
	}
}

// legacyResultsEnabled routes findings to the package-level AllResults channel
// for the non-GUI CLI consumer (PrintResults). The GUI leaves it disabled and
// consumes via the Hub instead.
var legacyResultsEnabled atomic.Bool

// EnableLegacyResults makes publishFinding forward every item to AllResults.
// It is used by the CLI entry point only.
func EnableLegacyResults() { legacyResultsEnabled.Store(true) }

// publishFinding is the single emission point for every ResultItem produced
// by a check (including admin findings). It enforces the run generation gate:
// once the active run has been stopped, its late findings are dropped instead
// of reaching subscribers. It then fans the item out to the Hub and, in CLI
// mode, to the legacy AllResults channel.
func publishFinding(item ResultItem) {
	if r := DefaultManager.Current(); r != nil && !r.Accepting() {
		// Stopped (or stop-committed) run: suppress late entries so the stopped
		// round can never pollute the stream or a future round.
		return
	}

	DefaultManager.Hub.Publish(item)

	if legacyResultsEnabled.Load() {
		// CLI mode has exactly one consumer (PrintResults); preserve the
		// original synchronous back-pressure semantics.
		AllResults <- item
	}
}

// RunPipeline is the standard GUI/manager execution body. It mirrors the
// historical package-main startChecks pipeline so all checks behave exactly as
// before, while emission flows through the lifecycle gate and Hub.
func RunPipeline(ver string, r *Run) {
	// Apply the address-family selection of this run before any check reads
	// it. Runs are serialized by the manager, so this never races another
	// pipeline; the writes also happen-before the check goroutines are spawned.
	util.SetGuiAddressFamilies(r.IPv4, r.IPv6)

	Start(ver)
	if util.SkipIPv4() {
		AdminCheck.Log(LogLevelAdmin, "SKIP_IPV4", "IPv4 checks are disabled")
	}
	if util.SkipIPv6() {
		AdminCheck.Log(LogLevelAdmin, "SKIP_IPV6", "IPv6 checks are disabled")
	}
	ExecuteChecks(r.Names)
	Finish(false)
}
