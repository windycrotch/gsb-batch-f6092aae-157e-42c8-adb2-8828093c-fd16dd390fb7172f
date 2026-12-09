package server_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tuxdotrs/trok/internal/client"
	"github.com/tuxdotrs/trok/internal/server"
)

// gsbEchoUpstream is a loopback TCP service used as the simulated local
// upstream. It can echo lines, delay replies, close after the first reply, or
// hang silently.
type gsbEchoUpstream struct {
	ln net.Listener

	mu              sync.Mutex
	conns           []net.Conn
	eof             chan struct{}
	delay           time.Duration
	closeAfterReply bool
	hang            bool
}

func gsbStartEchoUpstream(t *testing.T, delay time.Duration, closeAfterReply, hang bool) *gsbEchoUpstream {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("upstream listen: %v", err)
	}
	u := &gsbEchoUpstream{
		ln:              ln,
		eof:             make(chan struct{}, 256),
		delay:           delay,
		closeAfterReply: closeAfterReply,
		hang:            hang,
	}
	go u.acceptLoop()
	t.Cleanup(func() { _ = ln.Close() })
	return u
}

func (u *gsbEchoUpstream) Addr() string { return u.ln.Addr().String() }

func (u *gsbEchoUpstream) acceptLoop() {
	for {
		c, err := u.ln.Accept()
		if err != nil {
			return
		}
		u.mu.Lock()
		u.conns = append(u.conns, c)
		u.mu.Unlock()
		go u.handleConn(c)
	}
}

func (u *gsbEchoUpstream) signalEOF() {
	select {
	case u.eof <- struct{}{}:
	default:
	}
}

func (u *gsbEchoUpstream) handleConn(c net.Conn) {
	defer c.Close()
	if u.hang {
		// Hold the connection open without reading or replying.
		buf := make([]byte, 1)
		for {
			if _, err := c.Read(buf); err != nil {
				u.signalEOF()
				return
			}
		}
	}
	r := bufio.NewReader(c)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			u.signalEOF()
			return
		}
		if u.delay > 0 {
			time.Sleep(u.delay)
		}
		if _, err := c.Write([]byte(line)); err != nil {
			u.signalEOF()
			return
		}
		if u.closeAfterReply {
			u.signalEOF()
			return
		}
	}
}

// gsbStartServer builds and starts a real Trok server on a loopback ephemeral
// control port.
func gsbStartServer(t *testing.T, cfg server.Config) *server.Trok {
	t.Helper()
	if cfg.ControlAddr == "" {
		cfg.ControlAddr = "127.0.0.1:0"
	}
	cfg.WebAddr = "off"
	if cfg.PendingTimeout == 0 {
		cfg.PendingTimeout = 2 * time.Second
	}
	if cfg.DrainTimeout == 0 {
		cfg.DrainTimeout = time.Second
	}
	if cfg.ExitBudget == 0 {
		cfg.ExitBudget = 3 * time.Second
	}
	srv, err := server.New(cfg)
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	srv.Start()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	return srv
}

// gsbStartRealClient starts the actual trok client package against the server
// and returns the channel that receives the assigned public port.
func gsbStartRealClient(t *testing.T, ctrlAddr, upstreamAddr string) (*client.Trok, <-chan int) {
	t.Helper()
	_, portStr, _ := net.SplitHostPort(upstreamAddr)
	tc, err := client.NewTrokClient(ctrlAddr, "127.0.0.1:"+portStr, "0")
	if err != nil {
		t.Fatalf("client.NewTrokClient: %v", err)
	}
	portCh := make(chan int, 1)
	tc.OnEHLO = func(p int) {
		select {
		case portCh <- p:
		default:
		}
	}
	tc.Start()
	t.Cleanup(func() { tc.Stop() })
	return tc, portCh
}

func gsbWaitPort(t *testing.T, ch <-chan int) int {
	t.Helper()
	select {
	case p := <-ch:
		return p
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for EHLO assigned port")
		return 0
	}
}

// gsbRoundTrip opens a fresh visitor connection through the public port and
// performs one line request/echo response.
func gsbRoundTrip(t *testing.T, publicPort int, msg string) string {
	t.Helper()
	c, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", publicPort), 2*time.Second)
	if err != nil {
		t.Fatalf("dial public port %d: %v", publicPort, err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Write([]byte(msg + "\n")); err != nil {
		t.Fatalf("write visitor: %v", err)
	}
	line, err := bufio.NewReader(c).ReadString('\n')
	if err != nil {
		t.Fatalf("read echo for %q: %v", msg, err)
	}
	return strings.TrimSpace(line)
}

// gsbWaitConnClosed waits until a connection's peer observes EOF/error,
// ignoring read timeouts (which only mean the connection is still open).
func gsbWaitConnClosed(t *testing.T, c net.Conn, timeout time.Duration) time.Duration {
	t.Helper()
	start := time.Now()
	deadline := start.Add(timeout)
	for time.Now().Before(deadline) {
		_ = c.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		_, err := c.Read(make([]byte, 1))
		if err == nil {
			t.Fatalf("connection %p: unexpected data while expecting closure", c)
		}
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			continue
		}
		return time.Since(start)
	}
	t.Fatalf("connection not closed within %v", timeout)
	return 0
}

// gsbScriptedHELO speaks the control protocol with a raw socket (no trok
// client) and returns the control conn plus the assigned public port.
func gsbScriptedHELO(t *testing.T, ctrlAddr, portArg string) (net.Conn, *bufio.Reader, int) {
	t.Helper()
	c, err := net.DialTimeout("tcp", ctrlAddr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial control: %v", err)
	}
	r := bufio.NewReader(c)
	if _, err := fmt.Fprintf(c, "HELO %s\n", portArg); err != nil {
		t.Fatalf("send HELO: %v", err)
	}
	line, err := r.ReadString('\n')
	if err != nil {
		t.Fatalf("read EHLO: %v", err)
	}
	fields := strings.Fields(line)
	if len(fields) != 2 || fields[0] != "EHLO" {
		t.Fatalf("unexpected EHLO line: %q", line)
	}
	port, err := strconv.Atoi(fields[1])
	if err != nil {
		t.Fatalf("parse EHLO port %q: %v", fields[1], err)
	}
	return c, r, port
}

// gsbWaitStats polls the registry stats until pred holds or the timeout lapses.
func gsbWaitStats(t *testing.T, srv *server.Trok, pred func(server.Stats) bool, timeout time.Duration) server.Stats {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var st server.Stats
	for time.Now().Before(deadline) {
		st = srv.Manager().Stats()
		if pred(st) {
			return st
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("stats condition not met within %v; last=%+v", timeout, st)
	return st
}

// gsbWaitActive waits until at least one claimed session is relaying.
func gsbWaitActive(t *testing.T, srv *server.Trok) {
	t.Helper()
	gsbWaitStats(t, srv, func(st server.Stats) bool { return st.Active >= 1 }, 3*time.Second)
}

// TestE2E_RoundTripsThroughRealChain runs many sequential request/response
// round trips through the real server + real client + echo upstream.
func TestE2E_RoundTripsThroughRealChain(t *testing.T) {
	srv := gsbStartServer(t, server.Config{PendingTimeout: 2 * time.Second, DrainTimeout: time.Second})
	up := gsbStartEchoUpstream(t, 0, false, false)
	_, portCh := gsbStartRealClient(t, srv.ControlAddr(), up.Addr())
	pub := gsbWaitPort(t, portCh)

	const n = 50
	for i := 0; i < n; i++ {
		msg := fmt.Sprintf("req-%03d-payload", i)
		got := gsbRoundTrip(t, pub, msg)
		if got != msg {
			t.Fatalf("round trip %d: got %q want %q", i, got, msg)
		}
	}
	// Teardown of the last fresh visitor connection propagates asynchronously.
	st := gsbWaitStats(t, srv, func(st server.Stats) bool {
		return st.Claimed == int64(n) && st.Active == 0 && st.Pending == 0
	}, 3*time.Second)
	if st.Closed != int64(n) {
		t.Fatalf("closed sessions = %d, want %d (stats=%+v)", st.Closed, n, st)
	}
}

// TestE2E_Concurrent50Sessions drives 50 simultaneous visitor sessions and
// asserts none are lost and every response is correct.
func TestE2E_Concurrent50Sessions(t *testing.T) {
	srv := gsbStartServer(t, server.Config{PendingTimeout: 5 * time.Second, DrainTimeout: time.Second})
	up := gsbStartEchoUpstream(t, 0, false, false)
	_, portCh := gsbStartRealClient(t, srv.ControlAddr(), up.Addr())
	pub := gsbWaitPort(t, portCh)

	const n = 50
	var wg sync.WaitGroup
	errCh := make(chan error, n)
	wg.Add(n)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		i := i
		go func() {
			defer wg.Done()
			<-start
			msg := fmt.Sprintf("concurrent-%02d", i)
			got := gsbRoundTrip(t, pub, msg)
			if got != msg {
				errCh <- fmt.Errorf("session %d: got %q want %q", i, got, msg)
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
	st := srv.Manager().Stats()
	if st.Registered < n || st.Claimed < n {
		t.Fatalf("registry lost sessions: %+v", st)
	}
}

// TestE2E_IdleVisitorReapedByTimeout verifies an idle visitor on a scripted
// (non-claiming) client is actively closed after the pending ceiling.
func TestE2E_IdleVisitorReapedByTimeout(t *testing.T) {
	srv := gsbStartServer(t, server.Config{PendingTimeout: 200 * time.Millisecond, DrainTimeout: time.Second})
	ctrl, _, pub := gsbScriptedHELO(t, srv.ControlAddr(), "0")
	defer ctrl.Close()

	visitor, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", pub), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer visitor.Close()

	d := gsbWaitConnClosed(t, visitor, 3*time.Second)
	if d > 2*time.Second {
		t.Fatalf("idle visitor reaped too slowly: %v", d)
	}
	if srv.Manager().Stats().TimedOut < 1 {
		t.Fatalf("timeout counter not incremented: %+v", srv.Manager().Stats())
	}
}

// TestE2E_ControlDisconnectCleansOnlyOwnPending verifies A3/A8 in-process:
// dropping one scripted control connection closes its unclaimed visitors
// quickly while a second real client's forwarding keeps working.
func TestE2E_ControlDisconnectCleansOnlyOwnPending(t *testing.T) {
	srv := gsbStartServer(t, server.Config{PendingTimeout: time.Hour, DrainTimeout: time.Second})

	// Client A: scripted control that never claims.
	ctrlA, _, portA := gsbScriptedHELO(t, srv.ControlAddr(), "0")
	visA, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", portA), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer visA.Close()

	// Wait until A's visitor is registered.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && srv.Manager().Stats().Pending < 1 {
		time.Sleep(10 * time.Millisecond)
	}
	if srv.Manager().Stats().Pending < 1 {
		t.Fatal("visitor A was not registered")
	}

	// Client B: real trok client with a working echo upstream.
	upB := gsbStartEchoUpstream(t, 0, false, false)
	clientB, portBCh := gsbStartRealClient(t, srv.ControlAddr(), upB.Addr())
	portB := gsbWaitPort(t, portBCh)
	if got := gsbRoundTrip(t, portB, "before-a-down"); got != "before-a-down" {
		t.Fatalf("client B pre-check failed: %q", got)
	}

	// Kill A's control connection (equivalent to the client process dying).
	if err := ctrlA.Close(); err != nil {
		t.Fatal(err)
	}
	d := gsbWaitConnClosed(t, visA, 2*time.Second)
	if d > time.Second {
		t.Fatalf("pending sessions of dead client closed after %v (>1s contract)", d)
	}

	// B's established service must still forward correctly.
	for i := 0; i < 5; i++ {
		msg := fmt.Sprintf("after-a-down-%d", i)
		if got := gsbRoundTrip(t, portB, msg); got != msg {
			t.Fatalf("client B affected by A disconnect: got %q want %q", got, msg)
		}
	}
	clientB.Stop()
}

// TestE2E_VisitorClosePropagatesToUpstream verifies A7 direction teardown:
// when the visitor closes, the upstream connection is closed too.
func TestE2E_VisitorClosePropagatesToUpstream(t *testing.T) {
	srv := gsbStartServer(t, server.Config{PendingTimeout: time.Second, DrainTimeout: time.Second})
	up := gsbStartEchoUpstream(t, 0, false, false)
	_, portCh := gsbStartRealClient(t, srv.ControlAddr(), up.Addr())
	pub := gsbWaitPort(t, portCh)

	c, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", pub))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = c.Write([]byte("close-me\n"))
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := bufio.NewReader(c).ReadString('\n'); err != nil {
		t.Fatalf("echo before close: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case <-up.eof:
	case <-time.After(3 * time.Second):
		t.Fatal("upstream did not observe visitor-side close; dangling session")
	}
}

// TestE2E_UpstreamClosePropagatesToVisitor verifies the reverse direction:
// when the upstream ends, the visitor sees the tunnel close.
func TestE2E_UpstreamClosePropagatesToVisitor(t *testing.T) {
	srv := gsbStartServer(t, server.Config{PendingTimeout: time.Second, DrainTimeout: time.Second})
	up := gsbStartEchoUpstream(t, 0, true, false) // reply once then close upstream
	_, portCh := gsbStartRealClient(t, srv.ControlAddr(), up.Addr())
	pub := gsbWaitPort(t, portCh)

	c, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", pub))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := c.Write([]byte("upstream-closes-after-reply\n")); err != nil {
		t.Fatalf("write request: %v", err)
	}
	r := bufio.NewReader(c)
	if _, err := r.ReadString('\n'); err != nil {
		t.Fatalf("expected reply before upstream close: %v", err)
	}
	if _, err := r.ReadString('\n'); err == nil {
		t.Fatal("visitor expected EOF after upstream closed, but connection stayed open")
	}
}

// TestE2E_ShutdownDrainsActiveTransfer verifies A5's drain path: a transfer
// already in flight when shutdown starts is allowed to finish, and new
// connections are rejected.
func TestE2E_ShutdownDrainsActiveTransfer(t *testing.T) {
	srv := gsbStartServer(t, server.Config{PendingTimeout: time.Second, DrainTimeout: 800 * time.Millisecond})
	up := gsbStartEchoUpstream(t, 400*time.Millisecond, false, false)
	_, portCh := gsbStartRealClient(t, srv.ControlAddr(), up.Addr())
	pub := gsbWaitPort(t, portCh)

	vis, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", pub))
	if err != nil {
		t.Fatal(err)
	}
	_ = vis.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := vis.Write([]byte("slow-request\n")); err != nil {
		t.Fatal(err)
	}
	// Synchronize: the session must be claimed and relaying before the
	// shutdown signal, otherwise it is a pending session that cleanup closes.
	gsbWaitActive(t, srv)

	shutdownErr := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		shutdownErr <- srv.Shutdown(ctx)
	}()

	// The delayed reply must still arrive during the drain window.
	line, err := bufio.NewReader(vis).ReadString('\n')
	if err != nil {
		t.Fatalf("in-flight transfer did not complete during drain: %v", err)
	}
	if strings.TrimSpace(line) != "slow-request" {
		t.Fatalf("drained payload mismatch: %q", line)
	}
	_ = vis.Close()

	select {
	case err := <-shutdownErr:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("server Shutdown did not return within the 3s budget")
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

// TestE2E_ShutdownForceClosesHungSession verifies the drain deadline forces
// stuck sessions closed and Shutdown still returns promptly.
func TestE2E_ShutdownForceClosesHungSession(t *testing.T) {
	srv := gsbStartServer(t, server.Config{PendingTimeout: time.Second, DrainTimeout: 250 * time.Millisecond})
	up := gsbStartEchoUpstream(t, 0, false, true) // hang
	_, portCh := gsbStartRealClient(t, srv.ControlAddr(), up.Addr())
	pub := gsbWaitPort(t, portCh)

	vis, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", pub))
	if err != nil {
		t.Fatal(err)
	}
	defer vis.Close()
	if _, err := vis.Write([]byte("hang\n")); err != nil {
		t.Fatal(err)
	}
	// Wait until the hung session is claimed and actively relaying so the
	// drain deadline (not the pending cleanup) is what force-closes it.
	gsbWaitActive(t, srv)

	start := time.Now()
	shutdownErr := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		shutdownErr <- srv.Shutdown(ctx)
	}()

	d := gsbWaitConnClosed(t, vis, 3*time.Second)
	if d > 2*time.Second {
		t.Fatalf("hung visitor force-closed after %v", d)
	}

	select {
	case err := <-shutdownErr:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Shutdown exceeded the 3s budget")
	}
	if elapsed := time.Since(start); elapsed > 2500*time.Millisecond {
		t.Fatalf("shutdown took %v; expected ~drain window", elapsed)
	}
}
