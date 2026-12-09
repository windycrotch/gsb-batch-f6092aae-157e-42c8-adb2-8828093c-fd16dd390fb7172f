/*
Copyright © 2024 tux <0xtux@pm.me>
*/

package server

import (
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// sessionState is the explicit lifecycle state of one public connection.
type sessionState int32

const (
	// sessionPending: accepted from a visitor, registered, CNCT pushed to
	// the owning client, waiting for an ACPT claim.
	sessionPending sessionState = iota
	// sessionActive: claimed exactly once; the two legs are being relayed.
	sessionActive
	// sessionClosed: terminal; all sockets are closed and the session has
	// been removed from the registry.
	sessionClosed
)

func (s sessionState) String() string {
	switch s {
	case sessionPending:
		return "pending"
	case sessionActive:
		return "active"
	case sessionClosed:
		return "closed"
	default:
		return "unknown"
	}
}

// Session represents one visitor connection and everything attached to it.
//
// State transitions are guarded by an atomic CAS so that the pending-timeout
// reaper, the ACPT claim and endpoint/shutdown teardown can never double-claim
// or double-close a session.
type Session struct {
	id      string
	ownerID string

	// public is the visitor-facing connection accepted on the owner's
	// public listener (server side).
	public net.Conn

	createdAt time.Time

	state atomic.Int32 // sessionState

	// claimConn is the server side of the per-session ACPT connection
	// opened by the client. Set at claim time.
	claimMu   sync.Mutex
	claimConn net.Conn

	// timer reaps a pending session when the claim ceiling elapses.
	timer *time.Timer

	closeOnce sync.Once
	// closedCh is closed by closeConns exactly once.
	closedCh chan struct{}
}

func newSession(id, ownerID string, public net.Conn, pendingTimeout time.Duration, reap func(*Session)) *Session {
	s := &Session{
		id:        id,
		ownerID:   ownerID,
		public:    public,
		createdAt: time.Now(),
		closedCh:  make(chan struct{}),
	}
	s.state.Store(int32(sessionPending))
	if pendingTimeout > 0 {
		s.timer = time.AfterFunc(pendingTimeout, func() { reap(s) })
	}
	return s
}

func (s *Session) ID() string       { return s.id }
func (s *Session) Owner() string    { return s.ownerID }
func (s *Session) PublicConn() net.Conn { return s.public }
func (s *Session) CreatedAt() time.Time { return s.createdAt }

func (s *Session) State() sessionState {
	return sessionState(s.state.Load())
}

// casState atomically transitions from old to new.
func (s *Session) casState(old, new sessionState) bool {
	return s.state.CompareAndSwap(int32(old), int32(new))
}

func (s *Session) setClaimConn(c net.Conn) {
	s.claimMu.Lock()
	s.claimConn = c
	s.claimMu.Unlock()
}

func (s *Session) claimConnOrNil() net.Conn {
	s.claimMu.Lock()
	defer s.claimMu.Unlock()
	return s.claimConn
}

// stopTimer prevents the pending-timeout callback from firing. It does not wait
// for a callback that is already running; callers additionally re-check the
// session state under the registry lock.
func (s *Session) stopTimer() {
	if s.timer != nil {
		s.timer.Stop()
	}
}

// closeConns closes the visitor leg and, once claimed, the claim leg. Every
// underlying Close is guarded by sync.Once so concurrent teardown paths
// (timeout, claim failure, relay end, endpoint close, shutdown) are safe.
func (s *Session) closeConns() {
	s.closeOnce.Do(func() {
		s.stopTimer()
		_ = s.public.Close()
		s.claimMu.Lock()
		c := s.claimConn
		s.claimMu.Unlock()
		if c != nil {
			_ = c.Close()
		}
		close(s.closedCh)
	})
}

// Done returns a channel closed when the session's connections have been
// closed.
func (s *Session) Done() <-chan struct{} { return s.closedCh }

// enableKeepAlive turns on TCP keepalive for accepted connections so dead
// peers are noticed by the kernel even when no data flows.
func enableKeepAlive(c net.Conn) {
	tcp, ok := c.(*net.TCPConn)
	if !ok {
		return
	}
	_ = tcp.SetKeepAlive(true)
	_ = tcp.SetKeepAlivePeriod(30 * time.Second)
}
