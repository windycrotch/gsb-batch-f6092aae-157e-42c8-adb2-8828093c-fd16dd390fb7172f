package scanner

import (
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ilyxenc/rattle/internal/docker"
	"github.com/ilyxenc/rattle/internal/rules"
	"github.com/ilyxenc/rattle/internal/telegram"
)

// defaultDrainTimeout bounds graceful shutdown: after this long, Stop returns
// even if a notification delivery is still stuck (e.g. Telegram retries).
const defaultDrainTimeout = 5 * time.Second

// notifyFunc delivers a notification. It is a field so tests can replace the
// real Telegram sender.
type notifyFunc func(telegram.Notification)

// Engine is the per-log decision point shared by every scanner goroutine.
//
// Guarantees:
//
//   - Each log line reads the rule snapshot exactly once, so a single decision
//     is always made against one consistent rule version (atomic snapshot).
//   - After BeginShutdown every newly arriving line is rejected and no further
//     notification is emitted; in-flight decisions are awaited during Drain.
//   - Admission and shutdown are serialised by one mutex guarding an in-flight
//     counter + condition variable, so a counter increment can never race a
//     shutdown wait (the classic sync.WaitGroup Add/Wait hazard is avoided).
//   - The rule read itself stays lock-free (one atomic pointer load).
type Engine struct {
	store *rules.Store

	// shuttingDown flips once during graceful shutdown. Kept as an atomic so
	// the hot path can reject work without taking the gate lock in the common
	// (running) case.
	shuttingDown atomic.Bool

	// gate guards inflight together with the shutdown transition. cond is
	// signalled whenever inflight reaches zero.
	gate     sync.Mutex
	cond     *sync.Cond
	inflight int

	notify notifyFunc

	// drainTimeout is how long Drain waits for in-flight work.
	drainTimeout time.Duration
}

// NewEngine builds the decision engine over the given rule store.
func NewEngine(store *rules.Store) *Engine {
	e := &Engine{
		store:        store,
		notify:       telegram.Notify,
		drainTimeout: defaultDrainTimeout,
	}
	e.cond = sync.NewCond(&e.gate)
	return e
}

// Process handles one log line from one container. It is safe to call from many
// scanner goroutines concurrently.
//
// The decision (container admission + event detection) runs entirely against a
// single snapshot pointer, giving per-line version consistency without locks on
// the rule read.
func (e *Engine) Process(c docker.ContainerInfo, line string) {
	// Fast reject once shutdown begins, without taking the gate lock.
	if e.shuttingDown.Load() {
		return
	}

	// Register under the gate so this increment cannot race a Drain wait. If
	// shutdown started after the fast check above, reject here instead.
	e.gate.Lock()
	if e.shuttingDown.Load() {
		e.gate.Unlock()
		return
	}
	e.inflight++
	e.gate.Unlock()

	defer e.release()

	// Re-check after registration for safety against interleaved shutdown.
	if e.shuttingDown.Load() {
		return
	}

	snap := e.store.Current()
	if snap == nil {
		// No rules loaded yet: nothing to match against, fail open silently
		// rather than blocking the log pipeline.
		return
	}

	// Admission re-check against the current version makes container filter
	// changes effective immediately, even before scanner reconciliation runs.
	name := strings.ToLower(c.Name)
	image := strings.ToLower(c.Image)
	id := strings.ToLower(c.ID)
	if snap.ShouldIgnoreContainer(name, image, id, c.Labels) {
		return
	}

	eventType := snap.DetectEventType(line)
	if eventType == "" {
		return
	}

	// Never emit after shutdown, even for an in-flight decision.
	if e.shuttingDown.Load() {
		return
	}

	e.notify(telegram.Notification{
		Type:      telegram.NotificationLogEvent,
		EventType: eventType,
		Details:   line,
		Container: c,
	})
}

// release decrements the in-flight counter and wakes a waiting Drain when it
// reaches zero.
func (e *Engine) release() {
	e.gate.Lock()
	e.inflight--
	if e.inflight == 0 {
		e.cond.Broadcast()
	}
	e.gate.Unlock()
}

// BeginShutdown flips the shutdown flag. Afterwards Process rejects all new
// lines and emits no notifications. It is idempotent.
func (e *Engine) BeginShutdown() {
	e.gate.Lock()
	e.shuttingDown.Store(true)
	e.gate.Unlock()
}

// IsShuttingDown reports whether graceful shutdown has started.
func (e *Engine) IsShuttingDown() bool {
	return e.shuttingDown.Load()
}

// Drain marks shutdown (no new admissions) and waits until all in-flight
// decisions complete or the drain timeout elapses. It returns true when
// everything drained in time. Safe to call more than once.
func (e *Engine) Drain() bool {
	e.BeginShutdown()

	timer := time.NewTimer(e.drainTimeout)
	defer timer.Stop()

	done := make(chan struct{})
	go func() {
		e.gate.Lock()
		for e.inflight > 0 {
			e.cond.Wait()
		}
		e.gate.Unlock()
		close(done)
	}()

	select {
	case <-done:
		return true
	case <-timer.C:
		warn("rule engine drain timed out; exiting with in-flight work",
			"timeout", e.drainTimeout)
		return false
	}
}
