/*
Copyright © 2024 tux <0xtux@pm.me>
*/

package server

import (
	"context"
	"net"
	"sync"
	"sync/atomic"

	gonanoid "github.com/matoous/go-nanoid/v2"
	"github.com/rs/zerolog/log"
)

// Manager is the single concurrency-safe registry of public sessions and the
// endpoints (one per HELO control connection) that own them.
//
// All map mutations and state transitions happen under mu. The Session state
// CAS additionally makes claim-vs-timeout races resolve exactly once.
type Manager struct {
	cfg Config

	mu        sync.Mutex
	sessions  map[string]*Session // every live session, by id (pending + active)
	endpoints map[string]*Endpoint

	active map[string]*Session // claimed sessions currently being relayed
	wg     sync.WaitGroup       // one Add per successful claim, Done at finish

	shuttingDown atomic.Bool

	// Lifecycle counters for observability/tests.
	registeredCount atomic.Int64
	claimedCount    atomic.Int64
	timeoutCount    atomic.Int64
	closedCount     atomic.Int64
}

func NewManager(cfg Config) *Manager {
	return &Manager{
		cfg:       cfg,
		sessions:  make(map[string]*Session),
		endpoints: make(map[string]*Endpoint),
		active:    make(map[string]*Session),
	}
}

// Stats is an immutable snapshot of registry counters.
type Stats struct {
	Registered int64
	Claimed    int64
	TimedOut   int64
	Closed     int64
	Pending    int
	Active     int
	Endpoints  int
}

func (m *Manager) Stats() Stats {
	m.mu.Lock()
	defer m.mu.Unlock()
	pending := 0
	for _, s := range m.sessions {
		if s.State() == sessionPending {
			pending++
		}
	}
	return Stats{
		Registered: m.registeredCount.Load(),
		Claimed:    m.claimedCount.Load(),
		TimedOut:   m.timeoutCount.Load(),
		Closed:     m.closedCount.Load(),
		Pending:    pending,
		Active:     len(m.active),
		Endpoints:  len(m.endpoints),
	}
}

func (m *Manager) AddEndpoint(e *Endpoint) {
	m.mu.Lock()
	m.endpoints[e.id] = e
	m.mu.Unlock()
}

func (m *Manager) RemoveEndpoint(id string) {
	m.mu.Lock()
	delete(m.endpoints, id)
	m.mu.Unlock()
}

func (m *Manager) SnapshotEndpoints() []*Endpoint {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*Endpoint, 0, len(m.endpoints))
	for _, e := range m.endpoints {
		out = append(out, e)
	}
	return out
}

// RegisterPending records a freshly accepted visitor connection under the
// given owner and arms the claim-timeout reaper. It fails after shutdown has
// begun so no new sessions enter the registry.
func (m *Manager) RegisterPending(ownerID string, public net.Conn) (*Session, error) {
	id, err := gonanoid.New(12)
	if err != nil {
		return nil, err
	}
	s := newSession(id, ownerID, public, m.cfg.PendingTimeout, m.reapPending)

	m.mu.Lock()
	if m.shuttingDown.Load() {
		m.mu.Unlock()
		s.closeConns()
		return nil, ErrShuttingDown
	}
	m.sessions[id] = s
	m.mu.Unlock()

	m.registeredCount.Add(1)
	log.Info().
		Str("session", id).
		Str("owner", ownerID).
		Dur("pendingTimeout", m.cfg.PendingTimeout).
		Msg("visitor connected; session registered awaiting claim")
	return s, nil
}

// reapPending is the pending-timeout callback. It wins the state transition
// only if the session is still pending; a concurrent Claim that already flipped
// it to active makes this a no-op.
func (m *Manager) reapPending(s *Session) {
	m.mu.Lock()
	cur, ok := m.sessions[s.id]
	if !ok || cur != s {
		m.mu.Unlock()
		return
	}
	if !s.casState(sessionPending, sessionClosed) {
		// Claim won the race; the session is being relayed.
		m.mu.Unlock()
		return
	}
	delete(m.sessions, s.id)
	m.mu.Unlock()

	m.timeoutCount.Add(1)
	m.closedCount.Add(1)
	log.Info().Str("session", s.id).Str("owner", s.ownerID).
		Time("registeredAt", s.createdAt).
		Msg("pending claim ceiling reached; closing idle visitor connection")
	s.closeConns()
}

// Claim atomically assigns the ACPT connection to a pending session. Exactly
// one Claim for a given id can succeed: duplicate/late claims and claims after
// shutdown are rejected.
func (m *Manager) Claim(id string, claimConn net.Conn) (*Session, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.shuttingDown.Load() {
		return nil, false
	}
	s, ok := m.sessions[id]
	if !ok {
		return nil, false
	}
	if !s.casState(sessionPending, sessionActive) {
		// Already claimed (or closed by the reaper/owner cleanup).
		return nil, false
	}

	s.stopTimer()
	s.setClaimConn(claimConn)
	m.active[id] = s
	m.wg.Add(1)
	m.claimedCount.Add(1)

	log.Info().Str("session", id).Str("owner", s.ownerID).
		Msg("session claimed exactly once; entering bidirectional relay")
	return s, true
}

// Finish is called when a claimed session's relay has stopped. It removes the
// session from all registries and closes its sockets (idempotent).
func (m *Manager) Finish(s *Session) {
	m.mu.Lock()
	if s.State() == sessionActive {
		s.casState(sessionActive, sessionClosed)
	}
	delete(m.active, s.id)
	delete(m.sessions, s.id)
	m.mu.Unlock()

	m.wg.Done()
	m.closedCount.Add(1)
	s.closeConns()

	log.Info().Str("session", s.id).Str("owner", s.ownerID).
		Msg("session relay ended; both legs closed")
}

// CloseEndpointPending closes every still-pending session owned by endpoint
// id and removes the endpoint from the registry. Active (claimed) sessions
// are intentionally left untouched so other data paths keep working.
func (m *Manager) CloseEndpointPending(ownerID string) []*Session {
	victims := m.closePendingForOwner(ownerID)
	m.mu.Lock()
	delete(m.endpoints, ownerID)
	m.mu.Unlock()
	return victims
}

// ClosePendingForDrain closes the pending sessions of an endpoint during
// server shutdown but keeps the endpoint registered (and its HELO control
// connection open) so connected clients do not tear down their already
// forwarding sessions while the drain window is running.
func (m *Manager) ClosePendingForDrain(ownerID string) []*Session {
	return m.closePendingForOwner(ownerID)
}

func (m *Manager) closePendingForOwner(ownerID string) []*Session {
	m.mu.Lock()
	var victims []*Session
	for id, s := range m.sessions {
		if s.ownerID != ownerID {
			continue
		}
		if s.State() != sessionPending {
			continue
		}
		if s.casState(sessionPending, sessionClosed) {
			delete(m.sessions, id)
			victims = append(victims, s)
		}
	}
	m.mu.Unlock()

	for _, s := range victims {
		m.closedCount.Add(1)
		s.closeConns()
	}
	if len(victims) > 0 {
		log.Warn().Str("owner", ownerID).Int("closedPending", len(victims)).
			Msg("unclaimed public connections closed")
	}
	return victims
}

// BeginShutdown marks the registry closing: no new sessions/claims are
// accepted. Listeners are closed separately by Trok.Shutdown.
func (m *Manager) BeginShutdown() {
	m.shuttingDown.Store(true)
}

// WaitActive blocks until all claimed relays have finished or ctx expires.
// It returns true if every active session ended naturally.
func (m *Manager) WaitActive(ctx context.Context) bool {
	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	}
}

func (m *Manager) ActiveCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.active)
}

// ForceCloseActive closes both legs of every currently relaying session,
// unblocking their copy goroutines. Used after the drain window expires.
func (m *Manager) ForceCloseActive() {
	m.mu.Lock()
	active := make([]*Session, 0, len(m.active))
	for _, s := range m.active {
		active = append(active, s)
	}
	m.mu.Unlock()

	for _, s := range active {
		log.Warn().Str("session", s.id).Msg("drain window expired; force-closing session")
		s.closeConns()
	}
}
