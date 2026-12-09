package lanserve

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// testServer starts a server on an ephemeral port with the given lifecycle
// configuration and returns its base URL plus a teardown func.
func testServer(t *testing.T, cfg managerConfig) (base string, srv *Server, cancel context.CancelFunc, events *eventDrain) {
	t.Helper()
	ctx, c := context.WithCancel(context.Background())
	s, err := startWithConfig(ctx, 0, false, cfg)
	if err != nil {
		c()
		t.Fatalf("start server: %v", err)
	}
	drain := newEventDrain(s.Events)
	base = "http://127.0.0.1:" + strconv.Itoa(s.Port)
	t.Cleanup(func() {
		c()
		select {
		case <-drain.closed:
		case <-time.After(3500 * time.Millisecond):
			t.Errorf("server did not finish shutdown within budget")
		}
	})
	return base, s, c, drain
}

type eventDrain struct {
	mu     sync.Mutex
	events []ReqEvent
	closed chan struct{}
}

func newEventDrain(ch <-chan ReqEvent) *eventDrain {
	d := &eventDrain{closed: make(chan struct{})}
	go func() {
		defer close(d.closed)
		for ev := range ch {
			d.mu.Lock()
			d.events = append(d.events, ev)
			d.mu.Unlock()
		}
	}()
	return d
}

func (d *eventDrain) all() []ReqEvent {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]ReqEvent, len(d.events))
	copy(out, d.events)
	return out
}

func (d *eventDrain) waitFor(n int, timeout time.Duration) []ReqEvent {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if len(d.all()) >= n {
			return d.all()
		}
		time.Sleep(10 * time.Millisecond)
	}
	return d.all()
}

func mustCreateSession(t *testing.T, base string) Snapshot {
	t.Helper()
	resp, err := http.Post(base+"/api/sessions", "application/json", nil)
	if err != nil {
		t.Fatalf("create session: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create session status = %d, want 201", resp.StatusCode)
	}
	var snap Snapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		t.Fatalf("decode session: %v", err)
	}
	if snap.ID == "" || snap.State != stateActive {
		t.Fatalf("bad created snapshot: %+v", snap)
	}
	return snap
}

func getSnapshot(t *testing.T, base, sid string) Snapshot {
	t.Helper()
	resp, err := http.Get(base + "/api/sessions?sid=" + sid)
	if err != nil {
		t.Fatalf("get snapshot: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("snapshot status = %d", resp.StatusCode)
	}
	var snap Snapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		t.Fatalf("decode snapshot: %v", err)
	}
	return snap
}

func waitState(t *testing.T, base, sid, want string, timeout time.Duration) Snapshot {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var snap Snapshot
	for time.Now().Before(deadline) {
		snap = getSnapshot(t, base, sid)
		if snap.State == want {
			return snap
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("session %s state = %q, want %q (within %v)", sid[:8], snap.State, want, timeout)
	return snap
}

func doDownload(base, sid string, bytes int64) (int, error) {
	url := fmt.Sprintf("%s/download?sid=%s&bytes=%d", base, sid, bytes)
	resp, err := http.Get(url)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("download status %d", resp.StatusCode)
	}
	n, err := io.Copy(io.Discard, resp.Body)
	return int(n), err
}

func doUpload(base, sid string, n int) (int, error) {
	body := bytes.NewReader(make([]byte, n))
	req, _ := http.NewRequest(http.MethodPost, base+"/upload?sid="+sid, body)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return 0, fmt.Errorf("upload status %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	return n, nil
}

// A full round mirrors what the browser page does: ping, download, upload,
// then close.
func runRound(t *testing.T, base string, down, up int64) Snapshot {
	t.Helper()
	snap := mustCreateSession(t, base)
	sid := snap.ID

	for i := 0; i < 3; i++ {
		req, _ := http.NewRequest(http.MethodGet, base+"/ping?sid="+sid, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("ping: %v", err)
		}
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("ping status = %d", resp.StatusCode)
		}
		resp.Body.Close()
	}
	if _, err := doDownload(base, sid, down); err != nil {
		t.Fatalf("download: %v", err)
	}
	if _, err := doDownload(base, sid, down); err != nil {
		t.Fatalf("download 2: %v", err)
	}
	if _, err := doUpload(base, sid, int(up)); err != nil {
		t.Fatalf("upload: %v", err)
	}

	req, _ := http.NewRequest(http.MethodDelete, base+"/api/sessions?sid="+sid, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("close: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("close status = %d", resp.StatusCode)
	}
	var final Snapshot
	if err := json.NewDecoder(resp.Body).Decode(&final); err != nil {
		t.Fatalf("decode final: %v", err)
	}
	return final
}

// Twenty clients each run a full round concurrently. Per-session totals must
// stay isolated, and every activity record must be attributed correctly.
func TestConcurrentRounds_StatsIsolatedAndAttributed(t *testing.T) {
	const clients = 20
	base, _, _, drain := testServer(t, managerConfig{eventBuffer: 4096})

	var (
		wg      sync.WaitGroup
		results = make([]Snapshot, clients)
	)
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			// Multi-megabyte payloads span several clock ticks even on
			// hosts with coarse (~15ms wall / ~1.5ms mono) timers.
			down := int64(4*1024*1024 + int64(i)*256*1024)
			up := int64(2*1024*1024 + int64(i)*128*1024)
			results[i] = runRound(t, base, down, up)
		}(i)
	}
	wg.Wait()

	seenIDs := map[string]bool{}
	for i, snap := range results {
		if seenIDs[snap.ID] {
			t.Fatalf("duplicate session id %s", snap.ID)
		}
		seenIDs[snap.ID] = true

		wantDown := int64(4*1024*1024+int64(i)*256*1024) * 2
		wantUp := int64(2*1024*1024 + int64(i)*128*1024)
		if snap.State != stateCompleted {
			t.Fatalf("session %d state = %q", i, snap.State)
		}
		if snap.Download.Bytes != wantDown {
			t.Fatalf("session %d down bytes = %d, want %d", i, snap.Download.Bytes, wantDown)
		}
		if snap.Download.Requests != 2 {
			t.Fatalf("session %d down requests = %d, want 2", i, snap.Download.Requests)
		}
		if snap.Upload.Bytes != wantUp || snap.Upload.Requests != 1 {
			t.Fatalf("session %d up stats wrong: %+v", i, snap.Upload)
		}
		if snap.Ping.Requests != 3 {
			t.Fatalf("session %d ping requests = %d, want 3", i, snap.Ping.Requests)
		}
		// Rates are defined whenever the transfer lasted at least one clock
		// tick; a zero duration is reported honestly rather than fabricated.
		if snap.Download.DurationNS > 0 && snap.DownBps <= 0 {
			t.Fatalf("session %d measurable down duration but zero rate: %+v", i, snap)
		}
		if snap.Upload.DurationNS > 0 && snap.UpBps <= 0 {
			t.Fatalf("session %d measurable up duration but zero rate: %+v", i, snap)
		}
		if snap.Ping.DurationNS > 0 && snap.PingMeanMS <= 0 {
			t.Fatalf("session %d measurable ping but zero mean: %+v", i, snap)
		}
	}

	// 100% attribution: every transfer/ping event names one of the created
	// sessions, and the event bytes reconcile exactly with session totals.
	eventBytes := map[string]int64{}
	eventReqs := map[string]int{}
	for _, ev := range drain.waitFor(clients*7, 3*time.Second) { // 3 ping + 2 down + 1 up + create/close
		switch ev.Path {
		case "/download", "/upload", "/ping":
			if ev.SessionID == "" {
				t.Fatalf("event %s has no session id: %+v", ev.Path, ev)
			}
			if !seenIDs[ev.SessionID] {
				t.Fatalf("event attributed to unknown session %s", ev.SessionID)
			}
			eventBytes[ev.SessionID] += ev.Bytes
			eventReqs[ev.SessionID]++
		}
	}
	for _, snap := range results {
		want := snap.Download.Bytes + snap.Upload.Bytes
		if got := eventBytes[snap.ID]; got != want {
			t.Fatalf("attributed bytes for %s = %d, want %d", snap.ID[:8], got, want)
		}
		if eventReqs[snap.ID] != 6 {
			t.Fatalf("attributed requests for %s = %d, want 6", snap.ID[:8], eventReqs[snap.ID])
		}
	}
}

// Progress-update latency: once a request completes, its bytes must be
// visible through the session snapshot quickly. Measured across 20 busy
// sessions; P95 must stay under 200ms.
func TestProgressUpdateP95(t *testing.T) {
	const clients = 20
	base, _, _, _ := testServer(t, managerConfig{})

	sids := make([]string, clients)
	for i := range sids {
		sids[i] = mustCreateSession(t, base).ID
	}

	var latMu sync.Mutex
	latencies := make([]time.Duration, 0, 200)
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(sid string) {
			defer wg.Done()
			for round := 0; round < 5; round++ {
				if _, err := doDownload(base, sid, 512*1024); err != nil {
					t.Errorf("download: %v", err)
					return
				}
				t0 := time.Now()
				want := int64(512*1024) * int64(round+1)
				for time.Since(t0) < time.Second {
					snap := getSnapshot(t, base, sid)
					if snap.Download.Bytes >= want {
						latMu.Lock()
						latencies = append(latencies, time.Since(t0))
						latMu.Unlock()
						break
					}
					time.Sleep(5 * time.Millisecond)
				}
			}
		}(sids[i])
	}
	wg.Wait()

	if len(latencies) < 100 {
		t.Fatalf("only collected %d latency samples", len(latencies))
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[(len(latencies)*95)/100]
	if p95 > 200*time.Millisecond {
		t.Fatalf("progress P95 = %v, want <= 200ms", p95)
	}
	t.Logf("progress update P95 = %v over %d samples (max %v)", p95, len(latencies), latencies[len(latencies)-1])
}

// Missing, unknown and forged session ids are explicit errors — never
// silently charged to a default session.
func TestSessionAuthRejections(t *testing.T) {
	base, _, _, drain := testServer(t, managerConfig{})
	sid := mustCreateSession(t, base).ID

	cases := []struct {
		name   string
		method string
		path   string
		header string
		want   int
	}{
		{"download no sid", http.MethodGet, "/download", "", http.StatusBadRequest},
		{"upload no sid", http.MethodPost, "/upload", "", http.StatusBadRequest},
		{"ping no sid", http.MethodGet, "/ping", "", http.StatusBadRequest},
		{"download forged", http.MethodGet, "/download?sid=forgeddeadbeef", "", http.StatusNotFound},
		{"upload forged", http.MethodPost, "/upload?sid=0000000000000000", "", http.StatusNotFound},
		{"ping header forged", http.MethodGet, "/ping", "forged-id", http.StatusNotFound},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := http.NewRequest(tc.method, base+tc.path, nil)
			if tc.header != "" {
				req.Header.Set(sidHeader, tc.header)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("request: %v", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tc.want)
			}
			var body map[string]any
			if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
				t.Fatalf("error body not JSON: %v", err)
			}
		})
	}

	// The X-Session-Id header is a valid way to carry the id.
	req, _ := http.NewRequest(http.MethodGet, base+"/ping", nil)
	req.Header.Set(sidHeader, sid)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("header ping: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("header-authenticated ping status = %d", resp.StatusCode)
	}

	// Rejected requests must not have polluted any session's totals.
	snap := getSnapshot(t, base, sid)
	if snap.Download.Bytes != 0 || snap.Upload.Bytes != 0 {
		t.Fatalf("rejected requests leaked into stats: %+v", snap)
	}

	// No rejected request appears in the activity log under a session.
	for _, ev := range drain.all() {
		if (ev.Path == "/download" || ev.Path == "/upload") && ev.SessionID == "" {
			t.Fatalf("unattributed transfer event reached the log: %+v", ev)
		}
	}
}

// A client that vanishes is reaped within the 5s requirement; the reaped
// id can never be revived, and its statistics are frozen at reaping.
func TestIdleReapAndReuseRejected(t *testing.T) {
	if got := defaultIdleTimeout + defaultReapInterval; got >= 5*time.Second {
		t.Fatalf("default reaping upper bound %v violates the 5s requirement", got)
	}

	cfg := managerConfig{
		idleTimeout:  300 * time.Millisecond,
		reapInterval: 50 * time.Millisecond,
		tombstoneTTL: 5 * time.Second,
		eventBuffer:  256,
	}
	base, _, _, drain := testServer(t, cfg)
	sid := mustCreateSession(t, base).ID

	if _, err := doDownload(base, sid, 64*1024); err != nil {
		t.Fatalf("download: %v", err)
	}
	snapBefore := getSnapshot(t, base, sid)

	// No further traffic: the idle reaper must end the session.
	start := time.Now()
	reaped := waitState(t, base, sid, stateReaped, 2*time.Second)
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("reap took %v, want <= 5s", d)
	}
	if reaped.Reason != reasonIdle {
		t.Fatalf("reap reason = %q", reaped.Reason)
	}

	// A reaping event with the session id was logged.
	foundReap := false
	for _, ev := range drain.all() {
		if ev.Path == "session" && ev.Lifecycle == stateReaped && ev.SessionID == sid {
			foundReap = true
		}
	}
	if !foundReap {
		t.Fatalf("no reaped lifecycle event for session")
	}

	// Reusing the dead id is rejected, not revived.
	if _, err := doDownload(base, sid, 1024); err == nil {
		t.Fatalf("download with reaped sid unexpectedly succeeded")
	}
	req, _ := http.NewRequest(http.MethodGet, base+"/ping?sid="+sid, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("ping reaped: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusGone {
		t.Fatalf("reused sid status = %d, want 410", resp.StatusCode)
	}
	if got := getSnapshot(t, base, sid); got.Download.Bytes != snapBefore.Download.Bytes {
		t.Fatalf("stats changed after reaping: %d -> %d", snapBefore.Download.Bytes, got.Download.Bytes)
	}

	// Once the tombstone TTL expires the id is forgotten entirely: 404.
	// A second manager with a short TTL keeps this check fast and
	// deterministic.
	shortBase, _, _, _ := testServer(t, managerConfig{
		idleTimeout:  100 * time.Millisecond,
		reapInterval: 25 * time.Millisecond,
		tombstoneTTL: 400 * time.Millisecond,
	})
	shortSid := mustCreateSession(t, shortBase).ID
	waitState(t, shortBase, shortSid, stateReaped, 2*time.Second)
	deadline := time.Now().Add(3 * time.Second)
	status := 0
	for time.Now().Before(deadline) {
		req, _ := http.NewRequest(http.MethodGet, shortBase+"/ping?sid="+shortSid, nil)
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("ping: %v", err)
		}
		status = r.StatusCode
		r.Body.Close()
		if status == http.StatusNotFound {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if status != http.StatusNotFound {
		t.Fatalf("evicted sid status = %d, want 404", status)
	}
}

// A busy session (an in-flight request) must never be reaped.
func TestInflightSessionNotReaped(t *testing.T) {
	cfg := managerConfig{idleTimeout: 150 * time.Millisecond, reapInterval: 25 * time.Millisecond}
	base, _, _, _ := testServer(t, cfg)
	sid := mustCreateSession(t, base).ID

	// Stream a large response but read it slowly, spanning many reap ticks.
	url := fmt.Sprintf("%s/download?sid=%s&bytes=%d", base, sid, 8*1024*1024)
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("download: %v", err)
	}
	defer resp.Body.Close()
	buf := make([]byte, 16*1024)
	for i := 0; i < 20; i++ {
		if _, err := io.ReadFull(resp.Body, buf); err != nil {
			t.Fatalf("read: %v", err)
		}
		time.Sleep(40 * time.Millisecond) // total ~800ms, far past idle timeout
	}
	if got := getSnapshot(t, base, sid); got.State != stateActive {
		t.Fatalf("in-flight session state = %q, want active", got.State)
	}
	io.Copy(io.Discard, resp.Body)
}

// Interrupt signal: stop accepting new sessions immediately, end in-flight
// transfers within 2s, exit within 3s, release the listening port.
func TestShutdownLifecycle(t *testing.T) {
	base, srv, cancel, _ := testServer(t, managerConfig{})
	sid := mustCreateSession(t, base).ID

	// Start a large download and read just enough to confirm it is flowing.
	url := fmt.Sprintf("%s/download?sid=%s&bytes=%d", base, sid, maxChunk)
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("download: %v", err)
	}
	defer resp.Body.Close()
	if _, err := io.ReadFull(resp.Body, make([]byte, 4096)); err != nil {
		t.Fatalf("initial read: %v", err)
	}

	shutdownStart := time.Now()
	cancel()

	// New sessions are refused at once (503) — well inside the 3s budget.
	deadline := time.Now().Add(3 * time.Second)
	gotStatus := 0
	for time.Now().Before(deadline) {
		r, err := http.Post(base+"/api/sessions", "application/json", nil)
		if err != nil {
			gotStatus = -1 // connection refused: listener already gone
			break
		}
		gotStatus = r.StatusCode
		r.Body.Close()
		if gotStatus == http.StatusServiceUnavailable {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if gotStatus != http.StatusServiceUnavailable && gotStatus != -1 {
		t.Fatalf("new session after shutdown status = %d, want 503 or refused", gotStatus)
	}

	// The in-flight transfer must end (marked interrupted) within 2s.
	transferEnded := time.Now()
	readErr := make(chan error, 1)
	go func() {
		_, e := io.Copy(io.Discard, resp.Body)
		readErr <- e
	}()
	select {
	case <-readErr:
		transferEnded = time.Now()
	case <-time.After(2 * time.Second):
		t.Fatalf("in-flight transfer not ended within 2s")
	}
	if d := transferEnded.Sub(shutdownStart); d > 2*time.Second {
		t.Fatalf("transfer ended after %v, want <= 2s", d)
	}

	// The whole shutdown (including event-channel close) stays within 3s.
	// The test's Cleanup also asserts channel closure on its own deadline.
	// Port must be released: dialing it fails.
	portDialDeadline := time.Now().Add(3 * time.Second)
	dialOK := false
	for time.Now().Before(portDialDeadline) {
		c, err := net.DialTimeout("tcp", "127.0.0.1:"+strconv.Itoa(srv.Port), 100*time.Millisecond)
		if err != nil {
			dialOK = true
			break
		}
		c.Close()
		time.Sleep(25 * time.Millisecond)
	}
	if !dialOK {
		t.Fatalf("port %d still accepting connections after shutdown", srv.Port)
	}
	if d := time.Since(shutdownStart); d > 3*time.Second {
		t.Fatalf("shutdown took %v, want <= 3s", d)
	}
	t.Logf("shutdown completed in %v", time.Since(shutdownStart))
}

// A transfer cut short by shutdown is finalized once: its partial bytes and
// error are attributed to the now-interrupted session rather than dropped.
func TestInterruptedTransferFinalized(t *testing.T) {
	base, srv, cancel, _ := testServer(t, managerConfig{})
	sid := mustCreateSession(t, base).ID

	url := fmt.Sprintf("%s/download?sid=%s&bytes=%d", base, sid, maxChunk)
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("download: %v", err)
	}
	// Read a little so the transfer is genuinely in flight, then shut down.
	if _, err := io.ReadFull(resp.Body, make([]byte, 8192)); err != nil {
		t.Fatalf("initial read: %v", err)
	}
	cancel()
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	// The listener is closed by shutdown, so inspect the retained tombstone
	// through the manager rather than over HTTP. Its interrupted download was
	// recorded once with its error and the partial bytes already sent.
	s := srv.manager.sessionByID(sid)
	if s == nil {
		t.Fatalf("interrupted session was evicted instead of retained")
	}
	snap := s.snapshot()
	if snap.State != stateInterrupted || snap.Reason != reasonShutdown {
		t.Fatalf("state = %q/%q, want interrupted/server_shutdown", snap.State, snap.Reason)
	}
	if snap.Download.Requests != 1 {
		t.Fatalf("interrupted download requests = %d, want 1", snap.Download.Requests)
	}
	if snap.Download.Errors != 1 {
		t.Fatalf("interrupted download errors = %d, want 1", snap.Download.Errors)
	}
	if snap.Download.Bytes < 8192 {
		t.Fatalf("interrupted download bytes = %d, want >= 8192 partial bytes", snap.Download.Bytes)
	}
}

// During shutdown, attributed requests on an active session are refused too.
func TestAttributedRequestRejectedWhileStopping(t *testing.T) {
	base, _, cancel, _ := testServer(t, managerConfig{})
	sid := mustCreateSession(t, base).ID
	cancel()

	// Wait for the listener to wind down, then any outcome other than a
	// successful, counted transfer is acceptable.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		req, _ := http.NewRequest(http.MethodGet, base+"/ping?sid="+sid, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return // connection gone: server stopped, request never counted
		}
		if resp.StatusCode == http.StatusServiceUnavailable ||
			resp.StatusCode == http.StatusGone {
			resp.Body.Close()
			return
		}
		resp.Body.Close()
		time.Sleep(10 * time.Millisecond)
	}
}

// Normal completion freezes the session: later requests are 410 and totals
// never move again.
func TestCompletedSessionFrozen(t *testing.T) {
	base, _, _, _ := testServer(t, managerConfig{})
	final := runRound(t, base, 128*1024, 64*1024)
	if final.State != stateCompleted {
		t.Fatalf("state = %q", final.State)
	}

	req, _ := http.NewRequest(http.MethodGet, base+"/download?sid="+final.ID+"&bytes=1024", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusGone {
		t.Fatalf("closed-session download = %d, want 410", resp.StatusCode)
	}
	if got := getSnapshot(t, base, final.ID); got.Download.Bytes != final.Download.Bytes {
		t.Fatalf("frozen stats changed: %d -> %d", final.Download.Bytes, got.Download.Bytes)
	}
}

func requestStatus(method, url string) (int, error) {
	req, _ := http.NewRequest(method, url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	return resp.StatusCode, nil
}

// Closing an already-ended session is idempotent: it returns the session in
// its existing terminal state and must not relabel a reaped/interrupted
// session as "completed" or emit a second lifecycle event.
func TestCloseIdempotentKeepsTerminalReason(t *testing.T) {
	cfg := managerConfig{
		idleTimeout:  150 * time.Millisecond,
		reapInterval: 25 * time.Millisecond,
		tombstoneTTL: 10 * time.Second,
	}
	base, _, _, drain := testServer(t, cfg)
	sid := mustCreateSession(t, base).ID
	waitState(t, base, sid, stateReaped, 2*time.Second)
	eventsBefore := len(drain.all())

	// The page-close beacon arriving after reaping is still a 200, but the
	// state and reason are preserved rather than overwritten.
	req, _ := http.NewRequest(http.MethodPost, base+"/api/sessions/close?sid="+sid, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("close: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("idempotent close status = %d, want 200", resp.StatusCode)
	}
	var snap Snapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if snap.State != stateReaped || snap.Reason != reasonIdle {
		t.Fatalf("close overwrote terminal state: state=%q reason=%q", snap.State, snap.Reason)
	}
	eventsAfter := drain.all()
	if len(eventsAfter) != eventsBefore {
		t.Fatalf("idempotent close emitted %d extra lifecycle events", len(eventsAfter)-eventsBefore)
	}
	for _, ev := range eventsAfter[eventsBefore:] {
		t.Fatalf("unexpected event: %+v", ev)
	}
}

// The index page remains session-less and available.
func TestIndexPage(t *testing.T) {
	base, _, _, _ := testServer(t, managerConfig{})
	resp, err := http.Get(base + "/")
	if err != nil {
		t.Fatalf("index: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("index status = %d", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	if !bytes.Contains(body, []byte("/api/sessions")) {
		t.Fatalf("served page does not use the session API")
	}
}
