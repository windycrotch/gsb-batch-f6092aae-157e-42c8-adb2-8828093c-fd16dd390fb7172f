package server

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

// gsbPipePair returns two connected net.Pipe ends; the first is handed to the
// registry as a session leg, the second is used by the test to observe closes.
func gsbPipePair(t *testing.T) (leg net.Conn, peer net.Conn) {
	t.Helper()
	a, b := net.Pipe()
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	return a, b
}

func gsbWaitReadClosed(t *testing.T, c net.Conn, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		_ = c.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		_, err := c.Read(make([]byte, 1))
		if err == nil {
			t.Fatalf("connection %p: unexpected data while expecting closure", c)
		}
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			continue // still open
		}
		return // EOF/reset: peer closed
	}
	t.Fatalf("connection %p was not closed within %v", c, timeout)
}

// TestLifecycle_PendingTimeoutReapsIdleVisitor verifies the explicit claim
// ceiling closes the visitor connection and removes the registry entry.
func TestLifecycle_PendingTimeoutReapsIdleVisitor(t *testing.T) {
	mgr := NewManager(Config{PendingTimeout: 80 * time.Millisecond, DrainTimeout: time.Second, ExitBudget: 3 * time.Second})

	public, visitor := gsbPipePair(t)
	s, err := mgr.RegisterPending("owner-a", public)
	if err != nil {
		t.Fatalf("RegisterPending: %v", err)
	}
	if s.State() != sessionPending {
		t.Fatalf("initial state = %v, want pending", s.State())
	}

	gsbWaitReadClosed(t, visitor, 2*time.Second)

	// Give the reaper a moment to remove the map entry.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		st := mgr.Stats()
		if st.Pending == 0 && st.TimedOut == 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("session not reaped: stats=%+v", mgr.Stats())
}

// TestLifecycle_ClaimExactlyOnce verifies the atomic single-claim contract and
// that a late/duplicate claim is rejected.
func TestLifecycle_ClaimExactlyOnce(t *testing.T) {
	mgr := NewManager(Config{PendingTimeout: time.Hour})

	public, visitor := gsbPipePair(t)
	s, err := mgr.RegisterPending("owner-a", public)
	if err != nil {
		t.Fatal(err)
	}

	claimLeg, claimPeer := gsbPipePair(t)
	got, ok := mgr.Claim(s.ID(), claimLeg)
	if !ok || got != s {
		t.Fatalf("first Claim ok=%v got=%v want session %v", ok, got, s)
	}
	if s.State() != sessionActive {
		t.Fatalf("state after claim = %v, want active", s.State())
	}

	// Duplicate claim with a fresh connection must fail.
	dupLeg, _ := gsbPipePair(t)
	if _, ok := mgr.Claim(s.ID(), dupLeg); ok {
		t.Fatal("duplicate Claim unexpectedly succeeded")
	}

	// Unknown id fails.
	if _, ok := mgr.Claim("does-not-exist", claimLeg); ok {
		t.Fatal("Claim for unknown id unexpectedly succeeded")
	}

	if mgr.Stats().Active != 1 {
		t.Fatalf("active count = %d, want 1", mgr.Stats().Active)
	}

	mgr.Finish(s)
	if mgr.Stats().Active != 0 {
		t.Fatalf("active count after Finish = %d, want 0", mgr.Stats().Active)
	}
	gsbWaitReadClosed(t, visitor, time.Second)
	gsbWaitReadClosed(t, claimPeer, time.Second)
}

// gsbIsTimeout reports whether err is a deadline/timeout error from a net.Conn.
func gsbIsTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// TestLifecycle_EndpointCleanupIsolatesOwners verifies that dropping one
// endpoint closes only its own pending sessions; another owner's pending and
// active sessions survive.
func TestLifecycle_EndpointCleanupIsolatesOwners(t *testing.T) {
	mgr := NewManager(Config{PendingTimeout: time.Hour})

	pubA1, visA1 := gsbPipePair(t)
	pubA2, visA2 := gsbPipePair(t)
	pubB1, _ := gsbPipePair(t)
	pubB2, _ := gsbPipePair(t)

	sA1, _ := mgr.RegisterPending("owner-a", pubA1)
	sA2, _ := mgr.RegisterPending("owner-a", pubA2)
	sB1, _ := mgr.RegisterPending("owner-b", pubB1)
	sB2, _ := mgr.RegisterPending("owner-b", pubB2)
	_ = sA1
	_ = sA2
	_ = sB1

	// Claim B2 so it is active when A drops.
	claimB2, claimB2Peer := gsbPipePair(t)
	claimedB2, ok := mgr.Claim(sB2.ID(), claimB2)
	if !ok {
		t.Fatal("claim B2 failed")
	}

	victims := mgr.CloseEndpointPending("owner-a")
	if len(victims) != 2 {
		t.Fatalf("closed %d victims for owner-a, want 2", len(victims))
	}

	gsbWaitReadClosed(t, visA1, time.Second)
	gsbWaitReadClosed(t, visA2, time.Second)

	// Owner B's pending visitor stays open.
	_ = pubB1.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	if _, err := pubB1.Read(make([]byte, 1)); err == nil {
		t.Fatal("owner-b pending session was wrongly closed by owner-a cleanup")
	} else if !gsbIsTimeout(err) {
		t.Fatalf("unexpected read error on B1: %v", err)
	}

	// Owner B's active session remains registered and its legs stay open.
	if mgr.ActiveCount() != 1 {
		t.Fatalf("active count = %d, want 1 (B2)", mgr.ActiveCount())
	}
	_ = claimB2Peer.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	if _, err := claimB2Peer.Read(make([]byte, 1)); err == nil {
		t.Fatal("active B2 claim leg was closed by owner-a cleanup")
	} else if !gsbIsTimeout(err) {
		t.Fatalf("unexpected read error on B2 claim peer: %v", err)
	}

	mgr.Finish(claimedB2)
	_ = pubB1.Close()
	_ = pubB2.Close()
}

// TestLifecycle_ShutdownRejectsNewSessionsAndDrains verifies the shutdown
// gate and WaitActive/ForceClose semantics.
func TestLifecycle_ShutdownRejectsNewSessionsAndDrains(t *testing.T) {
	mgr := NewManager(Config{PendingTimeout: time.Hour})

	pub, visitor := gsbPipePair(t)
	s, err := mgr.RegisterPending("owner", pub)
	if err != nil {
		t.Fatal(err)
	}
	claim, _ := gsbPipePair(t)
	active, ok := mgr.Claim(s.ID(), claim)
	if !ok {
		t.Fatal("claim failed")
	}

	mgr.BeginShutdown()

	rejectedPub, rejectedVisitor := gsbPipePair(t)
	if _, err := mgr.RegisterPending("owner", rejectedPub); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("RegisterPending after shutdown err = %v, want ErrShuttingDown", err)
	}
	gsbWaitReadClosed(t, rejectedVisitor, time.Second)
	if _, ok := mgr.Claim(s.ID(), claim); ok {
		t.Fatal("Claim after shutdown must be rejected")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if mgr.WaitActive(ctx) {
		t.Fatal("WaitActive returned true while a session is active")
	}

	// Force close unblocks the session legs; Finish then releases the WG.
	mgr.ForceCloseActive()
	gsbWaitReadClosed(t, visitor, time.Second)

	mgr.Finish(active)

	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	if !mgr.WaitActive(ctx2) {
		t.Fatal("WaitActive did not return after Finish")
	}
}
