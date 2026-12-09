package scanner

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/events"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/client"
	"github.com/ilyxenc/rattle/internal/docker"
	"github.com/ilyxenc/rattle/internal/rules"
	"github.com/ilyxenc/rattle/internal/telegram"
)

// rulePollInterval is how often the scanner re-checks the database for rule
// changes. Combined with the in-process trigger, effective propagation latency
// stays within a few seconds without requiring a process restart.
const rulePollInterval = 2 * time.Second

// LogScanManager manages log scanners for all running containers and owns the
// atomic rule snapshot plus the shared decision engine.
type LogScanManager struct {
	Ctx      context.Context        // Shared context for cancellation
	Client   *client.Client         // Docker client
	Scanners map[string]*LogScanner // Map of active scanners by container ID
	Mu       sync.Mutex             // Mutex to protect Scanners map
	wg       sync.WaitGroup         // Tracks active scanner goroutines

	// Store publishes immutable rule snapshots; Engine performs every log
	// decision against the current snapshot.
	Store   *rules.Store
	engine  *Engine
	stopped atomic.Bool

	// reconciling serialises reconciliation: a burst of publishes collapses to
	// at most one running reconcile plus one pending run that re-reads the
	// latest snapshot, rather than piling up Docker API calls.
	reconciling    atomic.Bool
	reconcileAgain atomic.Bool
}

// NewLogScanManager creates a new LogScanManager instance, wiring the rule
// store (polled + manually triggerable) and the decision engine.
func NewLogScanManager(ctx context.Context, cli *client.Client) *LogScanManager {
	store := rules.NewStore(newDBRuleLoader())
	engine := NewEngine(store)

	m := &LogScanManager{
		Client:   cli,
		Ctx:      ctx,
		Scanners: make(map[string]*LogScanner),
		Store:    store,
		engine:   engine,
	}

	return m
}

// scheduleReconcile ensures a reconcile runs against the newest snapshot. If
// none is running it starts one; otherwise it sets a flag so the running loop
// performs one more pass after it finishes. This bounds goroutine growth even
// under hundreds of rapid rule changes.
func (m *LogScanManager) scheduleReconcile() {
	if m.engine.IsShuttingDown() {
		return
	}
	m.reconcileAgain.Store(true)
	if m.reconciling.CompareAndSwap(false, true) {
		go m.runReconcileLoop()
	}
}

// runReconcileLoop keeps reconciling while work is requested, then releases the
// reconciling flag.
func (m *LogScanManager) runReconcileLoop() {
	defer m.reconciling.Store(false)
	for m.reconcileAgain.CompareAndSwap(true, false) {
		if m.engine.IsShuttingDown() {
			return
		}
		m.reconcile()
	}
}

// Engine exposes the decision engine, mainly for observability/tests.
func (m *LogScanManager) Engine() *Engine { return m.engine }

// StartAll loads the initial rules, starts log scanners for every running
// container that passes the current snapshot, and launches the rule watcher and
// container event watcher.
func (m *LogScanManager) StartAll() error {
	// Initial load must succeed before scanning starts. A failure keeps the
	// store empty (readers fail open) but does not abort the process; the
	// background loop retries.
	if err := m.Store.Reload(); err != nil {
		warn("initial rule load failed; retrying in background",
			"error", err)
	}

	containers, err := m.Client.ContainerList(m.Ctx, container.ListOptions{
		All: false, // Only running containers
	})
	if err != nil {
		return err
	}

	// Save active containers for notification
	active := make([]docker.ContainerInfo, 0, len(containers))
	for _, c := range containers {
		ci := docker.NewContainerInfo(c)
		if m.shouldIgnore(ci) {
			continue
		}
		m.startScanner(c, true)
		active = append(active, ci)
	}

	telegram.Notify(telegram.Notification{
		Type:       telegram.NotificationContainersSummary,
		Containers: active,
	})

	// Only reconcile on rules published *after* the initial snapshot, so the
	// containers started above are not double-started/re-notified. The hook is
	// coalesced and asynchronous so Docker API calls never block the reload
	// loop or the per-log decision path.
	m.Store.SetPublishedHook(func(*rules.Snapshot) {
		m.scheduleReconcile()
	})
	go m.Store.Start(rulePollInterval)

	go m.watchContainerEvents()

	return nil
}

// StopAll performs graceful shutdown within the drain timeout:
//  1. stop accepting new log lines and suppress all further notifications,
//  2. cancel every scanner so reads terminate,
//  3. wait for in-flight decisions to finish (bounded by the drain timeout).
func (m *LogScanManager) StopAll() {
	if !m.stopped.CompareAndSwap(false, true) {
		return
	}

	// 1. Gate the decision path first: no new log is accepted, no alert goes
	// out for a stopped container.
	m.engine.BeginShutdown()

	// 2. Cancel scanner streams.
	m.Mu.Lock()
	for _, s := range m.Scanners {
		if s.Cancel != nil {
			s.Cancel()
		}
	}
	m.Mu.Unlock()

	// 3. Stop rule polling and wait for scanner goroutines + in-flight work,
	// bounded by the engine's drain timeout (5s).
	m.Store.Stop()

	drained := m.engine.Drain()

	scannerDone := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(scannerDone)
	}()
	select {
	case <-scannerDone:
	case <-time.After(m.engine.drainTimeout):
		warn("scanner goroutines did not stop within drain timeout")
	}

	if !drained {
		warn("shutdown completed before all in-flight decisions drained")
	}
}

// startScanner creates and starts a log scanner for the given container.
// If a scanner already exists, it will be stopped and replaced
func (m *LogScanManager) startScanner(c container.Summary, suppressNotify bool) {
	info := docker.NewContainerInfo(c)

	m.Mu.Lock()
	// Cancel and remove existing scanner if present
	if old, exists := m.Scanners[info.ID]; exists {
		if old.Cancel != nil {
			old.Cancel()
		}
		delete(m.Scanners, info.ID)
	}

	// Create new context for this scanner
	ctx, cancel := context.WithCancel(m.Ctx)

	s := &LogScanner{
		Client:         m.Client,
		Container:      info,
		OnLog:          m.engine.Process,
		Since:          time.Now(),
		ReconnectDelay: 5 * time.Second,
		MaxRetry:       0,
		Cancel:         cancel,
	}
	m.Scanners[info.ID] = s
	m.Mu.Unlock()

	// Notify about container start if not already started
	if !suppressNotify {
		telegram.Notify(telegram.Notification{
			Type:      telegram.NotificationContainerStart,
			Container: info,
		})
	}
	infof("Started scanner for container %s", info.Name)

	m.wg.Add(1) // Register a new scanner goroutine in the WaitGroup
	go func() {
		defer m.wg.Done() // Signal that this scanner goroutine has finished

		// Start log scanner
		err := s.Start(ctx)

		if err != nil {
			if !m.engine.IsShuttingDown() {
				telegram.Notify(telegram.Notification{
					Type:      telegram.NotificationContainerStopWithError,
					Container: info,
				})
			}
			warn("Scanner stopped", "container", info.Name, "error", err)
		}

		// Remove scanner from the registry
		m.Mu.Lock()
		delete(m.Scanners, info.ID)
		m.Mu.Unlock()

		// Skip notification if container stopped due to app shutdown
		if errors.Is(ctx.Err(), context.Canceled) || m.engine.IsShuttingDown() {
			return
		}

		// Notify only if not in shutdown mode
		telegram.Notify(telegram.Notification{
			Type:      telegram.NotificationContainerStop,
			Container: info,
		})
		infof("Scanner removed for container %s", info.Name)
	}()
}

// shouldIgnore evaluates a container against the current rule snapshot.
func (m *LogScanManager) shouldIgnore(ci docker.ContainerInfo) bool {
	snap := m.Store.Current()
	if snap == nil {
		return false // fail open before the first successful load
	}
	return shouldIgnoreWithSnapshot(snap, ci)
}

// reconcile starts scanners for newly admitted containers and stops scanners
// whose containers are now excluded, based on the freshly published snapshot.
// It runs after every successful reload so filter changes take effect without
// touching the decision hot path.
func (m *LogScanManager) reconcile() {
	if m.engine.IsShuttingDown() {
		return
	}

	snap := m.Store.Current()
	if snap == nil {
		return
	}

	// Stop scanners that the new snapshot excludes.
	m.Mu.Lock()
	var toStop []context.CancelFunc
	var stoppedIDs []string
	for id, s := range m.Scanners {
		if shouldIgnoreWithSnapshot(snap, s.Container) {
			if s.Cancel != nil {
				toStop = append(toStop, s.Cancel)
			}
			stoppedIDs = append(stoppedIDs, id)
		}
	}
	for _, id := range stoppedIDs {
		delete(m.Scanners, id)
	}
	m.Mu.Unlock()

	for _, cancel := range toStop {
		cancel()
	}

	// Start scanners for containers the new snapshot admits.
	containers, err := m.Client.ContainerList(m.Ctx, container.ListOptions{All: false})
	if err != nil {
		warn("reconcile: failed to list containers", "error", err)
		return
	}

	for _, c := range containers {
		ci := docker.NewContainerInfo(c)
		if shouldIgnoreWithSnapshot(snap, ci) {
			continue
		}
		m.Mu.Lock()
		_, exists := m.Scanners[ci.ID]
		m.Mu.Unlock()
		if !exists {
			m.startScanner(c, false)
		}
	}
}

// watchContainerEvents listens for Docker container start/stop/restart events and updates scanners accordingly
func (m *LogScanManager) watchContainerEvents() {
	eventFilter := filters.NewArgs()
	eventFilter.Add("type", "container")
	eventFilter.Add("event", "start")
	eventFilter.Add("event", "die")
	eventFilter.Add("event", "destroy")

	eventsCh, errsCh := m.Client.Events(m.Ctx, events.ListOptions{Filters: eventFilter})

	for {
		select {
		case <-m.Ctx.Done():
			return
		case event := <-eventsCh:
			id := event.Actor.ID
			name := event.Actor.Attributes["name"]

			switch event.Action {
			case "start":
				infof("Container started: %s", name)

				// Find full container info and start scanner
				containers, err := m.Client.ContainerList(m.Ctx, container.ListOptions{
					All: false,
				})
				if err != nil {
					errf("Failed to list containers: %v", err)
					continue
				}

				for _, c := range containers {
					if c.ID == id {
						ci := docker.NewContainerInfo(c)
						if m.shouldIgnore(ci) {
							infof("Ignored container %s due to filters", name)
							continue
						}

						m.startScanner(c, false)
						break
					}
				}
			case "die", "destroy":
				infof("Container stopped/destroyed: %s", name)

				// Cancel and remove scanner
				m.Mu.Lock()
				if s, ok := m.Scanners[id]; ok {
					if s.Cancel != nil {
						s.Cancel()
					}
					delete(m.Scanners, id)
					infof("Stopped scanner for container %s", name)
				}
				m.Mu.Unlock()
			}
		case err := <-errsCh:
			errf("Docker event error: %v", err)
			return
		}
	}
}
