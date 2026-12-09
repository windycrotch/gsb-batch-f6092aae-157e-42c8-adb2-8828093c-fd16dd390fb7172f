package vodka

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// dialSSE opens a raw TCP SSE connection and returns it together with a
// buffered reader already positioned past the response headers. The raw conn
// lets tests simulate a real browser tab disappearing (conn.Close).
func dialSSE(t *testing.T, rawurl string, xff string) (net.Conn, *bufio.Reader) {
	t.Helper()
	u, err := url.Parse(rawurl)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	conn, err := net.DialTimeout("tcp", u.Host, 5*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	req := "GET " + u.RequestURI() + " HTTP/1.1\r\nHost: " + u.Host + "\r\nAccept: text/event-stream\r\n"
	if xff != "" {
		req += "X-Forwarded-For: " + xff + "\r\n"
	}
	req += "Connection: close\r\n\r\n"
	if _, err := conn.Write([]byte(req)); err != nil {
		conn.Close()
		t.Fatalf("write request: %v", err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		conn.Close()
		t.Fatalf("read response: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(br, 4096))
		conn.Close()
		t.Fatalf("status = %d, body = %s", resp.StatusCode, body)
	}
	return conn, br
}

// readOneEvent blocks until one SSE block is available or the connection dies.
func readOneEvent(br *bufio.Reader) error {
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return err
		}
		if line == "\n" || line == "\r\n" {
			return nil // end of one SSE event block
		}
	}
}

func newLimitedTestServer(t *testing.T, quota int, handler SSEHandlerFunc) (*httptest.Server, *SSELimiter, *Engine) {
	t.Helper()
	app := NewRouter()
	// Trust loopback so X-Forwarded-For can simulate multiple egress IPs.
	if err := app.SetTrustedProxies([]string{"127.0.0.1/8", "::1/128"}); err != nil {
		t.Fatalf("trusted proxies: %v", err)
	}
	limiter := NewSSELimiter(quota)
	app.SSELimited("/events", limiter, handler)
	srv := httptest.NewServer(app)
	t.Cleanup(srv.Close)
	return srv, limiter, app
}

// tickHandler sends one event per second and exits when Done() closes.
func tickHandler(c *SSEContext) {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-c.Done():
			return
		case <-ticker.C:
			if err := c.Send("tick", M{"t": time.Now().UnixNano()}); err != nil {
				return
			}
		}
	}
}

func TestSSELimiterRejectsOverQuotaAndLeavesNoResources(t *testing.T) {
	srv, limiter, app := newLimitedTestServer(t, 2, tickHandler)

	// Two streams from the same egress IP: within quota.
	c1, _ := dialSSE(t, srv.URL+"/events", "203.0.113.7")
	c2, _ := dialSSE(t, srv.URL+"/events", "203.0.113.7")
	t.Cleanup(func() { c1.Close(); c2.Close() })

	waitFor(t, func() bool { return limiter.Active("203.0.113.7") == 2 }, time.Second,
		"quota occupancy 2")
	if got := app.ActiveSSE(); got != 2 {
		t.Fatalf("ActiveSSE = %d, want 2", got)
	}

	// Third stream: must be rejected fast with 429 and nothing must be tracked.
	client := &http.Client{Timeout: 5 * time.Second}
	start := time.Now()
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/events", nil)
	req.Header.Set("X-Forwarded-For", "203.0.113.7")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("rejected request: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests {
		// On the correct path the body is a small JSON error; the client
		// timeout bounds the read if the server wrongly opens a stream.
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		t.Fatalf("status = %d, want 429, body=%s", resp.StatusCode, body)
	}
	latency := time.Since(start)
	if latency > 10*time.Millisecond {
		t.Errorf("429 latency = %v, want <= 10ms", latency)
	}
	if got := limiter.Active("203.0.113.7"); got != 2 {
		t.Errorf("occupancy after reject = %d, want 2 (rejected request took no slot)", got)
	}
	if got := app.ActiveSSE(); got != 2 {
		t.Errorf("ActiveSSE after reject = %d, want 2", got)
	}
	if stats := limiter.Stats(); stats.Rejected != 1 || stats.Allowed != 2 {
		t.Errorf("stats = %+v, want allowed=2 rejected=1", stats)
	}
}

func TestSSELimiterExistingStreamsUnaffectedByRejection(t *testing.T) {
	srv, limiter, _ := newLimitedTestServer(t, 1, tickHandler)

	c1, br1 := dialSSE(t, srv.URL+"/events", "198.51.100.4")
	defer c1.Close()
	waitFor(t, func() bool { return limiter.Active("198.51.100.4") == 1 }, time.Second, "stream active")

	// Exhaust-and-reject attempts must not disturb the accepted stream.
	for i := 0; i < 5; i++ {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/events", nil)
		req.Header.Set("X-Forwarded-For", "198.51.100.4")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("reject request: %v", err)
		}
		if resp.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("attempt %d: status %d, want 429", i, resp.StatusCode)
		}
		resp.Body.Close()
	}

	if err := readOneEvent(br1); err != nil {
		t.Fatalf("existing stream stopped receiving events: %v", err)
	}
	if limiter.Active("198.51.100.4") != 1 {
		t.Fatal("existing stream lost its slot")
	}
}

func TestSSELimiterQuotaReleasedOnClientDisconnect(t *testing.T) {
	srv, limiter, app := newLimitedTestServer(t, 1, tickHandler)

	c1, _ := dialSSE(t, srv.URL+"/events", "192.0.2.55")
	waitFor(t, func() bool { return limiter.Active("192.0.2.55") == 1 }, time.Second, "stream active")

	// Simulate the user closing the browser tab.
	disconnectedAt := time.Now()
	c1.Close()

	waitFor(t, func() bool { return limiter.Active("192.0.2.55") == 0 }, 2*time.Second,
		"quota released after disconnect")
	if app.ActiveSSE() != 0 {
		t.Fatalf("ActiveSSE = %d, want 0", app.ActiveSSE())
	}
	if took := time.Since(disconnectedAt); took > 2*time.Second {
		t.Errorf("release took %v, want <= 2s", took)
	}

	// Quota restored: a new stream must establish normally.
	c2, _ := dialSSE(t, srv.URL+"/events", "192.0.2.55")
	defer c2.Close()
	waitFor(t, func() bool { return limiter.Active("192.0.2.55") == 1 }, time.Second, "new stream active")
}

func TestSSELimiterQuotaReleasedOnServerClose(t *testing.T) {
	srv, limiter, app := newLimitedTestServer(t, 2, tickHandler)

	c1, _ := dialSSE(t, srv.URL+"/events", "192.0.2.77")
	c2, _ := dialSSE(t, srv.URL+"/events", "192.0.2.77")
	defer c1.Close()
	defer c2.Close()
	waitFor(t, func() bool { return app.ActiveSSE() == 2 }, time.Second, "two streams active")

	closed := app.CloseAllSSE()
	if closed != 2 {
		t.Errorf("CloseAllSSE returned %d, want 2", closed)
	}

	waitFor(t, func() bool { return app.ActiveSSE() == 0 }, 2*time.Second, "registry empty")
	waitFor(t, func() bool { return limiter.Active("192.0.2.77") == 0 }, 2*time.Second, "quota released")

	// CloseAllSSE is idempotent.
	if n := app.CloseAllSSE(); n != 0 {
		t.Errorf("second CloseAllSSE = %d, want 0", n)
	}
}

func TestSSELimiterQuotaReleasedOnHandlerReturn(t *testing.T) {
	srv, limiter, app := newLimitedTestServer(t, 1, func(c *SSEContext) {
		_ = c.Send("hello", M{"n": 1})
		// Handler returns immediately: stream must still be reclaimed.
	})

	c1, br := dialSSE(t, srv.URL+"/events", "192.0.2.90")
	defer c1.Close()
	if err := readOneEvent(br); err != nil {
		t.Fatalf("event: %v", err)
	}

	waitFor(t, func() bool { return app.ActiveSSE() == 0 }, time.Second, "stream removed")
	waitFor(t, func() bool { return limiter.Active("192.0.2.90") == 0 }, time.Second, "slot released")
}

func TestSSELimiterQuotaReleasedExactlyOnce(t *testing.T) {
	srv, limiter, app := newLimitedTestServer(t, 1, tickHandler)

	c1, _ := dialSSE(t, srv.URL+"/events", "192.0.2.101")
	waitFor(t, func() bool { return app.ActiveSSE() == 1 }, time.Second, "stream active")

	// Hammer every teardown trigger concurrently: disconnect + server close.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); app.CloseAllSSE() }()
	}
	wg.Wait()
	c1.Close()

	waitFor(t, func() bool { return limiter.TotalActive() == 0 }, 2*time.Second, "all released")

	// The per-IP entry must have been deleted, not driven negative.
	if got := limiter.Active("192.0.2.101"); got != 0 {
		t.Fatalf("occupancy = %d, want 0 (no negative accounting)", got)
	}
}

func TestSSELimiterDifferentIPsIndependent(t *testing.T) {
	srv, limiter, app := newLimitedTestServer(t, 1, tickHandler)

	c1, _ := dialSSE(t, srv.URL+"/events", "192.0.2.1")
	c2, _ := dialSSE(t, srv.URL+"/events", "192.0.2.2")
	defer c1.Close()
	defer c2.Close()

	waitFor(t, func() bool { return app.ActiveSSE() == 2 }, time.Second, "two IPs active")
	if limiter.Active("192.0.2.1") != 1 || limiter.Active("192.0.2.2") != 1 {
		t.Fatalf("per-IP quota not independent: %+v", limiter.Stats())
	}

	// A third IP also gets its own fresh quota.
	c3, _ := dialSSE(t, srv.URL+"/events", "192.0.2.3")
	defer c3.Close()
	waitFor(t, func() bool { return app.ActiveSSE() == 3 }, time.Second, "third IP active")
}

func TestSSEContextCloseUnblocksDoneAndStopsWrites(t *testing.T) {
	app := NewRouter()
	var sc *SSEContext
	started := make(chan struct{})
	app.SSE("/events", func(c *SSEContext) {
		sc = c
		close(started)
		<-c.Done()
		// Writes after close must fail without touching the wire.
		if err := c.Send("late", M{}); !errors.Is(err, ErrSSEStreamClosed) {
			t.Errorf("post-close Send err = %v, want ErrSSEStreamClosed", err)
		}
	})
	srv := httptest.NewServer(app)
	defer srv.Close()

	conn, _ := dialSSE(t, srv.URL+"/events", "")
	defer conn.Close()
	<-started

	sc.Close()
	waitFor(t, func() bool { return app.ActiveSSE() == 0 }, time.Second, "stream reclaimed")
}

func TestSSEShutdownDrainsAllStreamsWithin3s(t *testing.T) {
	app := NewRouter()
	limiter := NewSSELimiter(10)
	app.SSELimited("/events", limiter, tickHandler)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := &http.Server{Handler: app}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		app.CloseAllSSE()
		_ = srv.Close()
	})

	conns := make([]net.Conn, 5)
	for i := range conns {
		conns[i], _ = dialSSE(t, "http://"+ln.Addr().String()+"/events", fmt.Sprintf("198.18.0.%d", i))
	}
	defer func() {
		for _, c := range conns {
			c.Close()
		}
	}()
	waitFor(t, func() bool { return app.ActiveSSE() == 5 }, time.Second, "5 streams active")

	// Server shutdown: terminate the long-lived SSE streams FIRST so their
	// handlers return, then drain the HTTP server. The whole sequence must
	// finish within 3 seconds.
	start := time.Now()
	app.CloseAllSSE()
	waitFor(t, func() bool { return app.ActiveSSE() == 0 }, 2*time.Second, "streams ended")
	waitFor(t, func() bool { return limiter.TotalActive() == 0 }, 2*time.Second, "quota released")

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("http shutdown: %v", err)
	}
	if took := time.Since(start); took > 3*time.Second {
		t.Errorf("shutdown took %v, want <= 3s", took)
	}

	// Nothing listens anymore: new connections fail.
	if _, err := net.DialTimeout("tcp", ln.Addr().String(), 500*time.Millisecond); err == nil {
		t.Error("listener still accepting after shutdown")
	}
}

func TestEngineShutdownViaRunClosesSSE(t *testing.T) {
	app := NewRouter()
	limiter := NewSSELimiter(5)
	app.SSELimited("/events", limiter, tickHandler)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close() // Run binds the address itself.

	serveErr := make(chan error, 1)
	go func() { serveErr <- app.Run(addr) }()
	t.Cleanup(func() {
		shCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = app.Shutdown(shCtx)
	})

	// Wait for Run to bind.
	var base string
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if c, err := net.DialTimeout("tcp", addr, 100*time.Millisecond); err == nil {
			c.Close()
			base = "http://" + addr
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if base == "" {
		t.Fatal("server never came up")
	}

	conn, _ := dialSSE(t, base+"/events", "203.0.113.50")
	defer conn.Close()
	waitFor(t, func() bool { return app.ActiveSSE() == 1 }, time.Second, "stream active")

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := app.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("Serve returned %v", err)
	}
	waitFor(t, func() bool { return app.ActiveSSE() == 0 }, time.Second, "stream gone")
	waitFor(t, func() bool { return limiter.TotalActive() == 0 }, time.Second, "quota gone")
}

func TestSSELimiterMapEntryDeletedAtZero(t *testing.T) {
	l := NewSSELimiter(2)
	if !l.tryAcquire("9.9.9.9") {
		t.Fatal("acquire")
	}
	l.release("9.9.9.9")

	l.mu.Lock()
	_, present := l.ips["9.9.9.9"]
	l.mu.Unlock()
	if present {
		t.Fatal("zero-occupancy IP entry should be deleted to bound memory")
	}

	// Releasing an unknown / already-removed IP must not panic or go negative.
	l.release("9.9.9.9")
}

func TestSSERejectedRequestWritesNoStreamBytes(t *testing.T) {
	srv, _, app := newLimitedTestServer(t, 1, tickHandler)

	conn, _ := dialSSE(t, srv.URL+"/events", "198.51.100.200")
	defer conn.Close()
	waitFor(t, func() bool { return app.ActiveSSE() == 1 }, time.Second, "stream active")

	// Raw request so we can inspect exactly what the reject path writes.
	c, err := net.DialTimeout("tcp", strings.TrimPrefix(srv.URL, "http://"), 5*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()
	fmt.Fprintf(c, "GET /events HTTP/1.1\r\nHost: x\r\nX-Forwarded-For: 198.51.100.200\r\n\r\n")
	br := bufio.NewReader(c)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Errorf("content-type %q", ct)
	}
	if resp.Header.Get("Content-Type") == "text/event-stream" {
		t.Error("rejected request must not be upgraded to event-stream")
	}
}

func TestSSELimiterFreshInstanceStartsAtZero(t *testing.T) {
	// Simulate a running process holding quota ...
	l1 := NewSSELimiter(3)
	l1.tryAcquire("5.5.5.5")
	l1.tryAcquire("5.5.5.5")
	if l1.TotalActive() != 2 {
		t.Fatalf("setup: total = %d, want 2", l1.TotalActive())
	}

	// ... then a process restart, which constructs a brand-new limiter.
	// Counters are in-memory only, so nothing carries over.
	l2 := NewSSELimiter(3)
	if l2.TotalActive() != 0 {
		t.Fatal("fresh limiter must start with zero occupancy")
	}
	if l2.Active("5.5.5.5") != 0 {
		t.Fatal("fresh limiter must retain no per-IP state")
	}
	if got := l2.Stats(); got.Allowed != 0 || got.Rejected != 0 {
		t.Fatalf("fresh limiter counters = %+v, want zero", got)
	}
}

func TestSSELimiterQuotaReleasedOnContextClose(t *testing.T) {
	// Handler terminates the stream itself via SSEContext.Close.
	srv, limiter, app := newLimitedTestServer(t, 1, func(c *SSEContext) {
		c.Close()
		<-c.Done()
	})

	conn, _ := dialSSE(t, srv.URL+"/events", "192.0.2.78")
	defer conn.Close()

	// Deterministic part: server-side Close refunds the slot.
	waitFor(t, func() bool { return app.ActiveSSE() == 0 }, 2*time.Second,
		"server-closed stream removed")
	waitFor(t, func() bool { return limiter.Active("192.0.2.78") == 0 }, 2*time.Second,
		"slot released after SSEContext.Close")

	// Reusability: a new connection must be accepted (a leaked slot would
	// make this 429). The handler self-closes, so we then assert the stable
	// end state (zero) rather than the transient active==1.
	conn2, _ := dialSSE(t, srv.URL+"/events", "192.0.2.78")
	defer conn2.Close()
	waitFor(t, func() bool { return app.ActiveSSE() == 0 }, 2*time.Second,
		"second stream settled without leaking")
	if limiter.TotalActive() != 0 {
		t.Fatalf("quota leak after reuse cycle: %d", limiter.TotalActive())
	}
}

func TestSSELimiterStatsCounters(t *testing.T) {
	l := NewSSELimiter(1)
	if !l.tryAcquire("1.1.1.1") {
		t.Fatal("acquire 1")
	}
	if l.tryAcquire("1.1.1.1") {
		t.Fatal("second acquire must fail")
	}
	if l.TotalActive() != 1 {
		t.Fatalf("total %d", l.TotalActive())
	}
	l.release("1.1.1.1")
	if l.TotalActive() != 0 {
		t.Fatalf("total after release %d", l.TotalActive())
	}
}

func TestSSELimiterQuotaReleasedAfterHandlerPanic(t *testing.T) {
	srv, limiter, app := newLimitedTestServer(t, 1, func(c *SSEContext) {
		_ = c.Send("before-panic", M{})
		panic("boom")
	})

	conn, _ := dialSSE(t, srv.URL+"/events", "192.0.2.150")
	defer conn.Close()

	waitFor(t, func() bool { return app.ActiveSSE() == 0 }, 2*time.Second, "panic stream removed")
	waitFor(t, func() bool { return limiter.Active("192.0.2.150") == 0 }, 2*time.Second,
		"slot released after panic")

	// Quota must be usable again: dialSSE fails the test if the server does
	// not return 200, which is what a still-occupied slot would produce.
	conn2, _ := dialSSE(t, srv.URL+"/events", "192.0.2.150")
	defer conn2.Close()
	waitFor(t, func() bool { return app.ActiveSSE() == 0 }, 2*time.Second,
		"post-panic stream settled without leaking")
	if limiter.TotalActive() != 0 {
		t.Fatalf("quota leak after panic reuse cycle: %d", limiter.TotalActive())
	}
}

// TestSSEConcurrentChurnNoQuotaLeak hammers the limiter from many goroutines
// and asserts occupancy never exceeds quota and always returns to zero.
func TestSSEConcurrentChurnNoQuotaLeak(t *testing.T) {
	srv, limiter, app := newLimitedTestServer(t, 8, tickHandler)

	var wg sync.WaitGroup
	var live atomic.Int64
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			ip := fmt.Sprintf("203.0.113.%d", g%4) // 4 IPs x quota 8
			for i := 0; i < 25; i++ {
				conn, err := net.DialTimeout("tcp", strings.TrimPrefix(srv.URL, "http://"), 5*time.Second)
				if err != nil {
					t.Errorf("dial: %v", err)
					return
				}
				fmt.Fprintf(conn, "GET /events HTTP/1.1\r\nHost: x\r\nX-Forwarded-For: %s\r\n\r\n", ip)
				br := bufio.NewReader(conn)
				resp, err := http.ReadResponse(br, nil)
				if err != nil {
					conn.Close()
					continue
				}
				if resp.StatusCode == http.StatusOK {
					live.Add(1)
					if limiter.Active(ip) > 8 {
						t.Errorf("quota exceeded for %s: %d", ip, limiter.Active(ip))
					}
					time.Sleep(time.Duration(2+(i%5)) * time.Millisecond)
					live.Add(-1)
				}
				// Raw TCP test client: the 200 path is an open chunked SSE
				// stream whose Body.Close would block for EOF. Closing the
				// underlying conn tears everything down; the server's
				// disconnect watcher reclaims the slot. For a 429 the small
				// JSON body is already buffered, so conn.Close is equally
				// sufficient.
				conn.Close()
			}
		}(g)
	}
	wg.Wait()

	waitFor(t, func() bool { return app.ActiveSSE() == 0 }, 3*time.Second, "all streams reclaimed")
	if limiter.TotalActive() != 0 {
		t.Fatalf("quota leak: %d slots still occupied", limiter.TotalActive())
	}
	if live.Load() != 0 {
		t.Fatalf("client bookkeeping leak: %d", live.Load())
	}
}

// waitFor polls cond until it becomes true or the timeout elapses.
func waitFor(t *testing.T, cond func() bool, timeout time.Duration, what string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}
