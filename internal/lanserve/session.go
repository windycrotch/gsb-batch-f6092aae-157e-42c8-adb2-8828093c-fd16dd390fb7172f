package lanserve

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Session lifecycle states. A session moves from active into exactly one
// terminal state and never returns to active.
const (
	stateActive      = "active"
	stateCompleted   = "completed"   // finished normally via DELETE /api/sessions
	stateInterrupted = "interrupted" // cut short by server shutdown
	stateReaped      = "reaped"      // client vanished; idle timeout fired
)

// Reasons recorded alongside terminal states.
const (
	reasonCompleted = "completed"
	reasonIdle      = "idle_timeout"
	reasonShutdown  = "server_shutdown"
)

// Lifecycle timings. The idle timeout is kept below the 5s reclamation
// requirement; the reaper tick bounds how quickly the timeout is noticed.
const (
	defaultIdleTimeout  = 4500 * time.Millisecond
	defaultReapInterval = 250 * time.Millisecond
	defaultTombstoneTTL = 10 * time.Minute
	defaultEventBuffer  = 256
)

type phase string

const (
	phaseDownload phase = "download"
	phaseUpload   phase = "upload"
	phasePing     phase = "ping"
)

// PhaseStats aggregates every request attributed to one session for one
// phase: byte totals and wall time are merged across repeated requests.
// Duration is accumulated in integer nanoseconds rather than time.Duration
// so sub-microsecond loopback requests don't round to zero.
type PhaseStats struct {
	Requests   int64 `json:"requests"`
	Bytes      int64 `json:"bytes"`
	DurationNS int64 `json:"-"`
	Errors     int64 `json:"errors"`
}

// Duration returns the accumulated wall time for the phase.
func (p PhaseStats) Duration() time.Duration {
	return time.Duration(p.DurationNS)
}

// DurationMS exposes the accumulated duration to JSON clients.
func (p PhaseStats) DurationMS() float64 {
	return float64(p.DurationNS) / 1e6
}

func (p PhaseStats) bitRate() float64 {
	if p.DurationNS <= 0 || p.Bytes <= 0 {
		return 0
	}
	return float64(p.Bytes) * 8 / (float64(p.DurationNS) / 1e9)
}

// MarshalJSON renders Duration as milliseconds instead of a Go duration.
func (p PhaseStats) MarshalJSON() ([]byte, error) {
	type wire struct {
		Requests   int64   `json:"requests"`
		Bytes      int64   `json:"bytes"`
		DurationMS float64 `json:"durationMs"`
		Errors     int64   `json:"errors"`
	}
	return json.Marshal(wire{p.Requests, p.Bytes, p.DurationMS(), p.Errors})
}

// Snapshot is an immutable point-in-time view of a session, safe to hand to
// HTTP responses and tests.
type Snapshot struct {
	ID              string     `json:"id"`
	State           string     `json:"state"`
	Reason          string     `json:"reason,omitempty"`
	CreatedAt       time.Time  `json:"createdAt"`
	LastAccess      time.Time  `json:"lastAccess"`
	Download        PhaseStats `json:"download"`
	Upload          PhaseStats `json:"upload"`
	Ping            PhaseStats `json:"ping"`
	DownBps         float64    `json:"downBps"`
	UpBps           float64    `json:"upBps"`
	PingMeanMS      float64    `json:"pingMeanMs"`
	PingJitterMS    float64    `json:"pingJitterMs"`
	ActiveTransfers int        `json:"activeTransfers"`
}

// Session is one browser test round. All of its download, upload and ping
// requests carry its ID; its statistics are never shared with another
// session.
type Session struct {
	id        string
	createdAt time.Time

	// Cancelled when the session reaches a terminal state. Handlers bind
	// their request context to this so transfers abort immediately on
	// reaping or shutdown.
	ctx    context.Context
	cancel context.CancelFunc

	mu         sync.Mutex
	state      string
	reason     string
	lastAccess time.Time
	inflight   int

	down, up, ping PhaseStats
	pingSamples    []time.Duration
}

// begin claims one in-flight request. It fails once the session has left
// the active state, so terminal sessions can never be revived.
func (s *Session) begin() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != stateActive {
		return false
	}
	s.inflight++
	s.lastAccess = time.Now()
	return true
}

// end releases a claim made by begin.
func (s *Session) end() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inflight > 0 {
		s.inflight--
	}
	s.lastAccess = time.Now()
}

// finish moves an active session into a terminal state. It reports whether
// the call performed the transition (only one caller ever sees true).
func (s *Session) finish(state, reason string) bool {
	s.mu.Lock()
	if s.state != stateActive {
		s.mu.Unlock()
		return false
	}
	s.state = state
	s.reason = reason
	s.lastAccess = time.Now()
	s.mu.Unlock()
	s.cancel()
	return true
}

// record merges one completed request into the phase totals. New requests
// can never start once a session leaves the active state (see begin), so the
// only non-active caller is a transfer already in flight when shutdown
// interrupted it: its partial bytes and error are finalized once. A
// completed or reaped session stays frozen.
func (s *Session) record(p phase, bytes int64, d time.Duration, failed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != stateActive && s.state != stateInterrupted {
		return
	}
	target := &s.down
	switch p {
	case phaseUpload:
		target = &s.up
	case phasePing:
		target = &s.ping
	}
	target.Requests++
	target.Bytes += bytes
	target.DurationNS += d.Nanoseconds()
	if failed {
		target.Errors++
	}
}

func (s *Session) addPing(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != stateActive {
		return
	}
	s.ping.Requests++
	s.ping.DurationNS += d.Nanoseconds()
	s.pingSamples = append(s.pingSamples, d)
	s.lastAccess = time.Now()
}

func (s *Session) snapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := Snapshot{
		ID:              s.id,
		State:           s.state,
		Reason:          s.reason,
		CreatedAt:       s.createdAt,
		LastAccess:      s.lastAccess,
		Download:        s.down,
		Upload:          s.up,
		Ping:            s.ping,
		ActiveTransfers: s.inflight,
		DownBps:         s.down.bitRate(),
		UpBps:           s.up.bitRate(),
	}
	if n := len(s.pingSamples); n > 0 {
		var sum time.Duration
		for _, d := range s.pingSamples {
			sum += d
		}
		snap.PingMeanMS = float64(sum.Microseconds()) / 1000.0 / float64(n)
		if n > 1 {
			var jit float64
			for i := 1; i < n; i++ {
				jit += absFloat(float64(s.pingSamples[i]-s.pingSamples[i-1]) / 1e6 * 1000.0)
			}
			snap.PingJitterMS = jit / float64(n-1)
		}
	}
	return snap
}

func absFloat(v float64) float64 {
	if v < 0 {
		return -v
	}
	return v
}

// monoNow returns a monotonic-only timestamp. On Windows the wall-clock
// reading of time.Now can have ~15ms granularity, which would make fast
// loopback transfers measure as zero duration; stripping the wall reading
// forces Sub to use the high-resolution monotonic (QPC) clock.
func monoNow() time.Time {
	return time.Now().Add(0)
}

func monoSince(t time.Time) time.Duration {
	return monoNow().Sub(t)
}

// apiError is an explicit, machine-readable failure for an API call.
type apiError struct {
	status int
	code   string
	msg    string
}

func (e apiError) Error() string { return e.code + ": " + e.msg }

var (
	errNoSession = apiError{http.StatusBadRequest, "session_required",
		"missing session id: pass ?sid=... or the X-Session-Id header"}
	errUnknown = apiError{http.StatusNotFound, "session_not_found",
		"no session exists with that id"}
	errClosed = apiError{http.StatusGone, "session_closed",
		"this session has ended and its id can no longer be used"}
	errStopping = apiError{http.StatusServiceUnavailable, "server_stopping",
		"the server is shutting down and accepts no new sessions or requests"}
	errInternal = apiError{http.StatusInternalServerError, "internal_error",
		"internal server error"}
)

func writeAPIError(w http.ResponseWriter, e apiError) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(e.status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]string{"code": e.code, "message": e.msg},
	})
}

// managerConfig holds the tunable lifecycle timings; zero fields fall back
// to defaults.
type managerConfig struct {
	idleTimeout  time.Duration
	reapInterval time.Duration
	tombstoneTTL time.Duration
	eventBuffer  int
}

// Manager owns every session and its background reaper.
type Manager struct {
	cfg    managerConfig
	events chan ReqEvent

	quit chan struct{}
	done chan struct{}

	mu       sync.RWMutex
	sessions map[string]*Session

	shuttingDown atomic.Bool

	emitMu sync.Mutex
	closed bool
}

func newManager(cfg managerConfig) *Manager {
	if cfg.idleTimeout <= 0 {
		cfg.idleTimeout = defaultIdleTimeout
	}
	if cfg.reapInterval <= 0 {
		cfg.reapInterval = defaultReapInterval
	}
	if cfg.tombstoneTTL <= 0 {
		cfg.tombstoneTTL = defaultTombstoneTTL
	}
	if cfg.eventBuffer <= 0 {
		cfg.eventBuffer = defaultEventBuffer
	}
	m := &Manager{
		cfg:      cfg,
		events:   make(chan ReqEvent, cfg.eventBuffer),
		quit:     make(chan struct{}),
		done:     make(chan struct{}),
		sessions: make(map[string]*Session),
	}
	go m.reaperLoop()
	return m
}

// Create allocates a fresh session with an unguessable random id.
func (m *Manager) Create() (*Session, apiError) {
	if m.shuttingDown.Load() {
		return nil, errStopping
	}
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return nil, errInternal
	}
	id := hex.EncodeToString(b[:])
	s := &Session{
		id:         id,
		createdAt:  time.Now(),
		lastAccess: time.Now(),
		state:      stateActive,
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())

	m.mu.Lock()
	if m.shuttingDown.Load() {
		m.mu.Unlock()
		s.cancel()
		return nil, errStopping
	}
	m.sessions[id] = s
	m.mu.Unlock()
	return s, apiError{}
}

// Get resolves an id to its active session. Missing ids are 400, unknown
// ids 404 and ended ids 410 — there is deliberately no default session a
// request could silently fall into.
func (m *Manager) Get(id string) (*Session, apiError) {
	if id == "" {
		return nil, errNoSession
	}
	m.mu.RLock()
	s, ok := m.sessions[id]
	m.mu.RUnlock()
	if !ok {
		return nil, errUnknown
	}
	s.mu.Lock()
	state := s.state
	s.mu.Unlock()
	if state != stateActive {
		return nil, errClosed
	}
	return s, apiError{}
}

func (m *Manager) sessionByID(id string) *Session {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sessions[id]
}

// Close ends a session deliberately. Ending an already ended id is
// idempotent; an unknown id is 404. The boolean reports whether this call
// performed the active→completed transition, so the caller only logs a
// "completed" lifecycle event when that actually happened (a reaped or
// interrupted session keeps its true terminal reason).
func (m *Manager) Close(id, reason string) (*Session, bool, apiError) {
	if id == "" {
		return nil, false, errNoSession
	}
	s := m.sessionByID(id)
	if s == nil {
		return nil, false, errUnknown
	}
	closed := s.finish(stateCompleted, reason)
	return s, closed, apiError{}
}

// Snapshot returns the current immutable view of a session.
func (m *Manager) Snapshot(id string) (Snapshot, apiError) {
	s, e := m.Get(id)
	if e.status != 0 {
		return Snapshot{}, e
	}
	return s.snapshot(), apiError{}
}

// beginShutdown flips the gate so no new session or attributed request is
// admitted from that instant on.
func (m *Manager) beginShutdown() {
	m.shuttingDown.Store(true)
}

// interruptAll pushes every active session into the interrupted state and
// waits until all in-flight requests have returned or ctx expires.
func (m *Manager) interruptAll(ctx context.Context) {
	m.mu.RLock()
	list := make([]*Session, 0, len(m.sessions))
	for _, s := range m.sessions {
		list = append(list, s)
	}
	m.mu.RUnlock()

	for _, s := range list {
		s.finish(stateInterrupted, reasonShutdown)
	}

	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		var inflight int
		for _, s := range list {
			s.mu.Lock()
			inflight += s.inflight
			s.mu.Unlock()
		}
		if inflight == 0 {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (m *Manager) stopReaper() {
	close(m.quit)
	<-m.done
}

// reaperLoop enforces the idle timeout and evicts expired tombstones.
func (m *Manager) reaperLoop() {
	defer close(m.done)
	ticker := time.NewTicker(m.cfg.reapInterval)
	defer ticker.Stop()
	for {
		select {
		case <-m.quit:
			return
		case now := <-ticker.C:
			m.sweep(now)
		}
	}
}

func (m *Manager) sweep(now time.Time) {
	var reaped, evicted []*Session

	m.mu.RLock()
	for _, s := range m.sessions {
		s.mu.Lock()
		switch {
		case s.state == stateActive && s.inflight == 0 &&
			now.Sub(s.lastAccess) > m.cfg.idleTimeout:
			s.state = stateReaped
			s.reason = reasonIdle
			s.lastAccess = now
			reaped = append(reaped, s)
		case s.state != stateActive && now.Sub(s.lastAccess) > m.cfg.tombstoneTTL:
			evicted = append(evicted, s)
		}
		s.mu.Unlock()
	}
	m.mu.RUnlock()

	for _, s := range reaped {
		// Cancel first so any blocked I/O bound to this session unwinds;
		// nothing new can begin because state is no longer active.
		s.cancel()
		m.emit(ReqEvent{
			Time:      time.Now(),
			ClientIP:  "-",
			SessionID: s.id,
			Path:      "session",
			Lifecycle: stateReaped,
		})
	}

	if len(evicted) > 0 {
		m.mu.Lock()
		for _, s := range evicted {
			if cur, ok := m.sessions[s.id]; ok && cur == s {
				delete(m.sessions, s.id)
			}
		}
		m.mu.Unlock()
		for _, s := range evicted {
			s.cancel()
		}
	}
}

// emit feeds the activity log. It is best-effort (drops when the buffer is
// full) and safe to call after the channel has been closed.
func (m *Manager) emit(ev ReqEvent) {
	m.emitMu.Lock()
	defer m.emitMu.Unlock()
	if m.closed {
		return
	}
	select {
	case m.events <- ev:
	default:
	}
}

func (m *Manager) closeEvents() {
	m.emitMu.Lock()
	defer m.emitMu.Unlock()
	if !m.closed {
		m.closed = true
		close(m.events)
	}
}
