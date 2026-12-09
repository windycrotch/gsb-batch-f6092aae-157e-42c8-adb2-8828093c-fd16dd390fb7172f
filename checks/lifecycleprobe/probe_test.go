// Package lifecycleprobe contains the deterministic lifecycle/budget probes that
// mirror the task's toolchain probes (TestGuiLifecycle,
// TestConcurrentStartStop, TestStartStopBudget). They exercise the real
// RunManager gate and the real gorilla-backed WSResultStream over httptest,
// using synthetic run bodies so they need no network or external config.
package lifecycleprobe

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/robert-kisteleki/netiscope/checks"
)

// installManager swaps the package-wide default manager used by the emission
// gate and returns a restore function. Each probe gets an isolated manager
// and hub so repeated -count runs cannot interfere.
func installManager(t *testing.T) *checks.RunManager {
	t.Helper()
	old := checks.DefaultManager
	mgr := checks.NewRunManager(checks.NewHub())
	checks.DefaultManager = mgr
	t.Cleanup(func() { checks.DefaultManager = old })
	return mgr
}

// frameSink collects every WS frame received by one client.
type frameSink struct {
	mu     sync.Mutex
	frames []checks.ResultItem
}

func (s *frameSink) add(f checks.ResultItem) {
	s.mu.Lock()
	s.frames = append(s.frames, f)
	s.mu.Unlock()
}

func (s *frameSink) snapshot() []checks.ResultItem {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]checks.ResultItem, len(s.frames))
	copy(out, s.frames)
	return out
}

func (s *frameSink) countMnemonic(prefix string) int {
	n := 0
	for _, f := range s.snapshot() {
		if strings.HasPrefix(f.Mnemonic, prefix) {
			n++
		}
	}
	return n
}

func (s *frameSink) hasMnemonic(sub string) bool {
	for _, f := range s.snapshot() {
		if strings.Contains(f.Mnemonic, sub) {
			return true
		}
	}
	return false
}

// dialWS starts the real WSResultStream on an httptest server and connects one
// gorilla client that records frames into the sink.
func dialWS(t *testing.T, mgr *checks.RunManager) (*websocket.Conn, *frameSink, func()) {
	t.Helper()
	stream := checks.NewWSResultStream(mgr.Hub)
	srv := httptest.NewServer(stream)
	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(url+"/api/results/", nil)
	if err != nil {
		srv.Close()
		t.Fatalf("dial websocket: %v", err)
	}

	sink := &frameSink{}
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var item checks.ResultItem
			if err := json.Unmarshal(data, &item); err == nil {
				sink.add(item)
			}
		}
	}()

	cleanup := func() {
		_ = conn.Close()
		<-readDone
		srv.Close()
	}
	return conn, sink, cleanup
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	if !cond() {
		t.Fatalf("timeout waiting for: %s", msg)
	}
}

func waitIdle(t *testing.T, mgr *checks.RunManager, timeout time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := mgr.WaitIdle(ctx); err != nil {
		t.Fatalf("manager did not become idle within %v: %v", timeout, err)
	}
}

// quietFor asserts the sink receives no new frames during d.
func quietFor(t *testing.T, sink *frameSink, d time.Duration) {
	t.Helper()
	before := len(sink.snapshot())
	time.Sleep(d)
	after := len(sink.snapshot())
	if after != before {
		t.Fatalf("stream produced %d new frame(s) after stop (before=%d after=%d)", after-before, before, after)
	}
}

// TestGuiLifecycle covers reject-on-overlap, validation errors, idle stop,
// stop gating of late entries and clean restart with round isolation.
func TestGuiLifecycle(t *testing.T) {
	mgr := installManager(t)

	// Boundary validation: empty and unknown names are recognizable errors.
	if _, err := mgr.Start([]string{}); !errors.Is(err, checks.ErrNoChecks) {
		t.Fatalf("empty checks: expected ErrNoChecks, got %v", err)
	}
	if _, err := mgr.Start([]string{"not_a_real_check"}); !errors.Is(err, checks.ErrUnknownCheck) {
		t.Fatalf("unknown check: expected ErrUnknownCheck, got %v", err)
	}
	if _, err := mgr.Start([]string{""}); !errors.Is(err, checks.ErrUnknownCheck) {
		t.Fatalf("empty name: expected ErrUnknownCheck, got %v", err)
	}

	// Stop while idle is a successful no-op.
	if r := mgr.Stop(); r != nil {
		t.Fatalf("idle stop returned run %d, want nil", r.ID)
	}

	_, sink, cleanupWS := dialWS(t, mgr)
	defer cleanupWS()

	// Run body emits five round-marked findings through the real gated
	// AdminCheck emission path, waits for stop, then simulates a check's late
	// finding produced after the stop transition (still inside the run, so
	// the slot is occupied and the closed gate must drop it).
	mgr.RunFn = func(r *checks.Run, _ []string) {
		for i := 0; i < 5; i++ {
			checks.AdminCheck.Log(checks.LogLevelInfo,
				fmt.Sprintf("PROBE_RUN_%d_ITEM_%d", r.ID, i), "synthetic")
			time.Sleep(5 * time.Millisecond)
		}
		<-r.StopCh()
		checks.AdminCheck.Log(checks.LogLevelError,
			fmt.Sprintf("PROBE_LATE_RUN_%d", r.ID), "late after stop")
	}

	r1, err := mgr.Start([]string{"network_interfaces"})
	if err != nil {
		t.Fatalf("first start: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return sink.countMnemonic(fmt.Sprintf("PROBE_RUN_%d_ITEM_", r1.ID)) == 5
	}, "all run-1 markers")

	// A second start while run 1 is live must be rejected, not stacked.
	_, err = mgr.Start([]string{"network_interfaces"})
	var busy *checks.RunActiveError
	if !errors.As(err, &busy) {
		t.Fatalf("overlapping start: expected *RunActiveError, got %T %v", err, err)
	}
	if !errors.Is(err, checks.ErrRunAlreadyActive) {
		t.Fatalf("overlapping start: expected wrapped ErrRunAlreadyActive, got %v", err)
	}
	if busy.Active.ID != r1.ID {
		t.Fatalf("busy error carries run %d, want %d", busy.Active.ID, r1.ID)
	}

	// Stop commits the gate and signals the run; its post-stop late finding
	// must be suppressed.
	mgr.Stop()
	select {
	case <-r1.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("run 1 did not finish after stop")
	}
	waitIdle(t, mgr, 5*time.Second)

	if sink.hasMnemonic(fmt.Sprintf("PROBE_LATE_RUN_%d", r1.ID)) {
		t.Fatal("late finding from stopped run reached the WebSocket stream")
	}
	quietFor(t, sink, 150*time.Millisecond)

	// Immediate restart must work and produce a distinct round's markers.
	mgr.RunFn = func(r *checks.Run, _ []string) {
		for i := 0; i < 3; i++ {
			checks.AdminCheck.Log(checks.LogLevelInfo,
				fmt.Sprintf("PROBE_RUN_%d_ITEM_%d", r.ID, i), "synthetic round 2")
			time.Sleep(5 * time.Millisecond)
		}
		<-r.StopCh()
		checks.AdminCheck.Log(checks.LogLevelError,
			fmt.Sprintf("PROBE_LATE_RUN_%d", r.ID), "late after stop")
	}
	r2, err := mgr.Start([]string{"network_interfaces"})
	if err != nil {
		t.Fatalf("restart after stop: %v", err)
	}
	if r2.ID == r1.ID {
		t.Fatalf("new run reused id %d", r2.ID)
	}
	waitFor(t, 2*time.Second, func() bool {
		return sink.countMnemonic(fmt.Sprintf("PROBE_RUN_%d_ITEM_", r2.ID)) == 3
	}, "all run-2 markers")

	mgr.Stop()
	select {
	case <-r2.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("run 2 did not finish after stop")
	}
	waitIdle(t, mgr, 5*time.Second)

	if sink.hasMnemonic(fmt.Sprintf("PROBE_LATE_RUN_%d", r2.ID)) {
		t.Fatal("late finding from stopped run 2 reached the WebSocket stream")
	}
	quietFor(t, sink, 150*time.Millisecond)

	// Round isolation: exactly the expected markers per round, no cross-round
	// items after the restart.
	if got := sink.countMnemonic(fmt.Sprintf("PROBE_RUN_%d_ITEM_", r1.ID)); got != 5 {
		t.Fatalf("run-1 marker count = %d, want 5", got)
	}
	if got := sink.countMnemonic(fmt.Sprintf("PROBE_RUN_%d_ITEM_", r2.ID)); got != 3 {
		t.Fatalf("run-2 marker count = %d, want 3", got)
	}
}

// TestConcurrentStartStop hammers start/stop concurrently; under -race it
// verifies there are no data races, no deadlocks and no overlapping runs.
func TestConcurrentStartStop(t *testing.T) {
	mgr := installManager(t)

	var started atomic.Int64
	mgr.RunFn = func(r *checks.Run, _ []string) {
		started.Add(1)
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-r.StopCh():
				return
			case <-r.Context().Done():
				return
			case <-ticker.C:
				checks.AdminCheck.Log(checks.LogLevelDetail,
					fmt.Sprintf("PROBE_CONCURRENT_RUN_%d", r.ID), "beat")
			}
		}
	}

	var wg sync.WaitGroup
	// Workers alternate start/stop; busy rejections are expected and fine.
	for w := 0; w < 12; w++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				if (i+seed)%2 == 0 {
					_, _ = mgr.Start([]string{"network_interfaces"})
				} else {
					_ = mgr.Stop()
				}
				runtime.Gosched()
			}
		}(w)
	}
	// Pure stop/status hammering.
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				_ = mgr.Stop()
				_ = mgr.Current()
				runtime.Gosched()
			}
		}()
	}

	wg.Wait()

	mgr.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := mgr.WaitIdle(ctx); err != nil {
		t.Fatalf("manager failed to reach idle under concurrent load: %v", err)
	}
}

// TestStartStopBudget validates the latency/goroutine/memory budget at the
// lifecycle layer and the 20-subscriber fan-out P95 through the real WS path.
func TestStartStopBudget(t *testing.T) {
	mgr := installManager(t)

	// Instantly-completing run for start-latency sampling.
	mgr.RunFn = func(r *checks.Run, _ []string) {}

	// Warm up.
	for i := 0; i < 10; i++ {
		r, err := mgr.Start([]string{"network_interfaces"})
		if err != nil {
			t.Fatalf("warmup start: %v", err)
		}
		<-r.Done()
		waitIdle(t, mgr, time.Second)
	}

	// P95 of start while idle (manager decision + validation + goroutine spawn).
	startLat := make([]time.Duration, 0, 200)
	for i := 0; i < 200; i++ {
		t0 := time.Now()
		r, err := mgr.Start([]string{"network_interfaces"})
		d := time.Since(t0)
		if err != nil {
			t.Fatalf("idle start %d: %v", i, err)
		}
		startLat = append(startLat, d)
		<-r.Done()
		waitIdle(t, mgr, time.Second)
	}
	if p95 := percentileDuration(startLat, 0.95); p95 > 50*time.Millisecond {
		t.Fatalf("idle start P95 = %v exceeds 50ms (max=%v)", p95, maxDuration(startLat))
	}
	t.Logf("idle start P95=%v max=%v", percentileDuration(startLat, 0.95), maxDuration(startLat))

	// P95 of stop while idle.
	stopIdleLat := make([]time.Duration, 0, 200)
	for i := 0; i < 200; i++ {
		t0 := time.Now()
		_ = mgr.Stop()
		stopIdleLat = append(stopIdleLat, time.Since(t0))
	}
	if p95 := percentileDuration(stopIdleLat, 0.95); p95 > 50*time.Millisecond {
		t.Fatalf("idle stop P95 = %v exceeds 50ms", p95)
	}
	t.Logf("idle stop P95=%v max=%v", percentileDuration(stopIdleLat, 0.95), maxDuration(stopIdleLat))

	// Blocking run for running-stop sampling and the leak cycles.
	mgr.RunFn = func(r *checks.Run, _ []string) { <-r.StopCh() }

	stopRunLat := make([]time.Duration, 0, 100)
	for i := 0; i < 100; i++ {
		r, err := mgr.Start([]string{"network_interfaces"})
		if err != nil {
			t.Fatalf("running cycle start %d: %v", i, err)
		}
		waitFor(t, time.Second, func() bool { return mgr.Current() == r }, "run registered")
		t0 := time.Now()
		mgr.Stop()
		stopRunLat = append(stopRunLat, time.Since(t0))
		select {
		case <-r.Done():
		case <-time.After(5 * time.Second):
			t.Fatalf("cycle %d run did not stop", i)
		}
	}
	if p95 := percentileDuration(stopRunLat, 0.95); p95 > 50*time.Millisecond {
		t.Fatalf("running stop P95 = %v exceeds 50ms (max=%v)", p95, maxDuration(stopRunLat))
	}
	t.Logf("running stop P95=%v max=%v", percentileDuration(stopRunLat, 0.95), maxDuration(stopRunLat))

	// ---- 200 start-stop cycles: goroutine + resident memory growth ----
	runtime.GC()
	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()
	var baseMem runtime.MemStats
	runtime.ReadMemStats(&baseMem)

	for i := 0; i < 200; i++ {
		r, err := mgr.Start([]string{"network_interfaces"})
		if err != nil {
			t.Fatalf("leak cycle start %d: %v", i, err)
		}
		mgr.Stop()
		select {
		case <-r.Done():
		case <-time.After(5 * time.Second):
			t.Fatalf("leak cycle %d did not end", i)
		}
	}

	// Let deferred cleanup/GC settle, then measure.
	time.Sleep(100 * time.Millisecond)
	runtime.GC()
	runtime.GC()
	afterGoroutines := runtime.NumGoroutine()
	var afterMem runtime.MemStats
	runtime.ReadMemStats(&afterMem)

	growth := afterGoroutines - baseGoroutines
	if growth < 0 {
		growth = -growth
	}
	t.Logf("goroutines base=%d after=%d delta=%d", baseGoroutines, afterGoroutines, afterGoroutines-baseGoroutines)
	if growth > 10 {
		t.Fatalf("goroutine count did not return to baseline: delta=%d (base=%d after=%d)",
			afterGoroutines-baseGoroutines, baseGoroutines, afterGoroutines)
	}
	heapGrowth := int64(afterMem.HeapAlloc) - int64(baseMem.HeapAlloc)
	t.Logf("heap alloc growth=%d bytes (%.2f MiB); Sys growth=%d",
		heapGrowth, float64(heapGrowth)/(1<<20), int64(afterMem.Sys)-int64(baseMem.Sys))
	if heapGrowth > 32<<20 {
		t.Fatalf("heap growth %d bytes exceeds 32MiB", heapGrowth)
	}

	// ---- 20 concurrent WS subscribers: fan-out P95 <= 200ms ----
	fanoutMgr := checks.NewRunManager(checks.NewHub())
	stream := checks.NewWSResultStream(fanoutMgr.Hub)
	srv := httptest.NewServer(stream)
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/api/results/"

	const subscribers = 20
	const items = 120
	type recv struct {
		seq int
		at  time.Time
	}
	var clientWg sync.WaitGroup
	recvMu := sync.Mutex{}
	received := make([][]recv, subscribers)
	conns := make([]*websocket.Conn, subscribers)
	for i := 0; i < subscribers; i++ {
		conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			t.Fatalf("subscriber %d dial: %v", i, err)
		}
		conns[i] = conn
		clientWg.Add(1)
		go func(idx int, c *websocket.Conn) {
			defer clientWg.Done()
			for {
				_, data, err := c.ReadMessage()
				if err != nil {
					return
				}
				var item checks.ResultItem
				if json.Unmarshal(data, &item) != nil {
					continue
				}
				var seq int
				if _, err := fmt.Sscanf(item.Mnemonic, "FANOUT_%d", &seq); err != nil {
					continue
				}
				recvMu.Lock()
				received[idx] = append(received[idx], recv{seq: seq, at: time.Now()})
				recvMu.Unlock()
			}
		}(i, conn)
	}
	defer func() {
		for _, c := range conns {
			_ = c.Close()
		}
		clientWg.Wait()
	}()

	waitFor(t, 2*time.Second, func() bool {
		return fanoutMgr.Hub.SubscriberCount() == subscribers
	}, "20 subscribers registered")

	barrierLat := make([]time.Duration, 0, items)
	for seq := 0; seq < items; seq++ {
		item := checks.ResultItem{Check: "probe", Level: checks.LogLevelInfo, Mnemonic: fmt.Sprintf("FANOUT_%d", seq), Details: "x"}
		t0 := time.Now()
		fanoutMgr.Hub.Publish(item)

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			recvMu.Lock()
			ok := true
			for i := 0; i < subscribers; i++ {
				got := false
				for _, r := range received[i] {
					if r.seq == seq {
						got = true
						break
					}
				}
				if !got {
					ok = false
					break
				}
			}
			recvMu.Unlock()
			if ok {
				break
			}
			time.Sleep(time.Millisecond)
		}

		// Barrier latency = time until the slowest of the 20 clients got seq.
		var worst time.Duration
		recvMu.Lock()
		for i := 0; i < subscribers; i++ {
			for _, r := range received[i] {
				if r.seq == seq {
					if d := r.at.Sub(t0); d > worst {
						worst = d
					}
					break
				}
			}
		}
		recvMu.Unlock()
		barrierLat = append(barrierLat, worst)
		if worst > 200*time.Millisecond {
			t.Fatalf("item %d barrier latency %v > 200ms", seq, worst)
		}
	}

	p95 := percentileDuration(barrierLat, 0.95)
	t.Logf("fan-out barrier P95=%v max=%v (subscribers=%d items=%d)", p95, maxDuration(barrierLat), subscribers, items)
	if p95 > 200*time.Millisecond {
		t.Fatalf("20-subscriber fan-out P95=%v exceeds 200ms", p95)
	}

	// Every subscriber must have received every item (broadcast, not competing
	// consumers).
	for i := 0; i < subscribers; i++ {
		recvMu.Lock()
		n := len(received[i])
		recvMu.Unlock()
		if n != items {
			t.Fatalf("subscriber %d received %d items, want %d", i, n, items)
		}
	}

	// Closing all clients must remove every subscription (no hub/goroutine
	// leak across reconnects).
	for _, c := range conns {
		_ = c.Close()
	}
	waitFor(t, 3*time.Second, func() bool {
		return fanoutMgr.Hub.SubscriberCount() == 0
	}, "all subscriptions removed after disconnect")
}

func percentileDuration(values []time.Duration, p float64) time.Duration {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), values...)
	slices.Sort(sorted)
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}

func maxDuration(values []time.Duration) time.Duration {
	var m time.Duration
	for _, v := range values {
		if v > m {
			m = v
		}
	}
	return m
}
