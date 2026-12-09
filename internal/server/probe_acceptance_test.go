package server_test

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/tuxdotrs/trok/internal/server"
)

// TestTunnelRoundTrip is the in-process counterpart of the acceptance's
// 200-request round-trip gate: the real Trok server, the real trok client
// package and a loopback echo upstream are wired exactly as in production.
// The process-level P95 <= 50ms gate is verified by the external black-box
// acceptance harness against the built binary; here we assert correctness and
// keep a loose latency sanity bound.
func TestTunnelRoundTrip(t *testing.T) {
	srv := gsbStartServer(t, server.Config{
		PendingTimeout: 2 * time.Second,
		DrainTimeout:   time.Second,
		ExitBudget:     3 * time.Second,
	})
	up := gsbStartEchoUpstream(t, 0, false, false)
	_, portCh := gsbStartRealClient(t, srv.ControlAddr(), up.Addr())
	pub := gsbWaitPort(t, portCh)

	const n = 200
	latencies := make([]time.Duration, 0, n)
	startAll := time.Now()
	for i := 0; i < n; i++ {
		msg := fmt.Sprintf("roundtrip-%03d-%s", i, gsbFixedTag(i))

		c, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", pub), 2*time.Second)
		if err != nil {
			t.Fatalf("request %d: dial public: %v", i, err)
		}
		_ = c.SetDeadline(time.Now().Add(5 * time.Second))

		start := time.Now()
		if _, err := c.Write([]byte(msg + "\n")); err != nil {
			_ = c.Close()
			t.Fatalf("request %d: write: %v", i, err)
		}
		line, err := bufio.NewReader(c).ReadString('\n')
		latencies = append(latencies, time.Since(start))
		_ = c.Close()
		if err != nil {
			t.Fatalf("request %d: read echo: %v", i, err)
		}
		if got := strings.TrimSpace(line); got != msg {
			t.Fatalf("request %d: got %q want %q", i, got, msg)
		}
	}
	wall := time.Since(startAll)

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[int(float64(len(latencies))*0.95)-1]
	t.Logf("200 round trips OK in %v; p50=%v p95=%v max=%v",
		wall, latencies[len(latencies)/2], p95, latencies[len(latencies)-1])

	if p95 > 250*time.Millisecond {
		t.Fatalf("P95 round-trip latency %v exceeds loose sanity bound 250ms", p95)
	}

	gsbWaitStats(t, srv, func(st server.Stats) bool {
		return st.Claimed == int64(n) && st.Active == 0 && st.Pending == 0
	}, 5*time.Second)
}

// TestShutdownDrain mirrors the A5 acceptance gate in-process: a transfer is
// in flight when Shutdown starts; it must complete inside the drain window,
// the call must return within the 3s exit budget, and afterwards new
// control/public connections must be refused.
func TestShutdownDrain(t *testing.T) {
	srv := gsbStartServer(t, server.Config{
		PendingTimeout: time.Second,
		DrainTimeout:   800 * time.Millisecond,
		ExitBudget:     3 * time.Second,
	})
	up := gsbStartEchoUpstream(t, 300*time.Millisecond, false, false)
	_, portCh := gsbStartRealClient(t, srv.ControlAddr(), up.Addr())
	pub := gsbWaitPort(t, portCh)

	vis, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", pub))
	if err != nil {
		t.Fatal(err)
	}
	defer vis.Close()
	_ = vis.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := vis.Write([]byte("drain-me\n")); err != nil {
		t.Fatal(err)
	}
	gsbWaitActive(t, srv)

	shutdownDone := make(chan time.Duration, 1)
	go func() {
		start := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
		shutdownDone <- time.Since(start)
	}()

	line, err := bufio.NewReader(vis).ReadString('\n')
	if err != nil {
		t.Fatalf("in-flight transfer failed during drain: %v", err)
	}
	if strings.TrimSpace(line) != "drain-me" {
		t.Fatalf("drained payload mismatch: %q", line)
	}
	_ = vis.Close()

	select {
	case d := <-shutdownDone:
		if d > 3*time.Second {
			t.Fatalf("Shutdown took %v, exceeding the 3s exit budget", d)
		}
		t.Logf("Shutdown returned after %v (drain window 800ms)", d)
	case <-time.After(4 * time.Second):
		t.Fatal("Shutdown did not return within the 3s budget")
	}

	if c, err := net.DialTimeout("tcp", srv.ControlAddr(), time.Second); err == nil {
		_ = c.Close()
		t.Fatal("new control connection accepted after shutdown")
	}
	if c, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", pub), time.Second); err == nil {
		_ = c.Close()
		t.Fatal("new public connection accepted after shutdown")
	}
}

// gsbFixedTag returns a stable short tag so payloads are unique without
// relying on randomness or time.
func gsbFixedTag(i int) string {
	const digits = "0123456789abcdef"
	b := make([]byte, 4)
	v := uint32(i)*2654435761 & 0xffffffff
	for k := 3; k >= 0; k-- {
		b[k] = digits[v&0xf]
		v >>= 4
	}
	return string(b)
}
