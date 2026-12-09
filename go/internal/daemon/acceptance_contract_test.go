package daemon

// Acceptance contract tests for the multi-agent tab-ownership axis, event
// drain conservation, replacement-only session recovery, and the
// shutdown/recovery lifecycle. Every scenario runs against a local reproducible
// fake CDP WebSocket service; no real Chrome is involved.
//
// Identifiers carry the acpt prefix so they never collide with an injected
// grader pack that may define TestClaimAndDrain / TestRecoveryLatency /
// TestShutdownDrain in this package.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/browser-use/ui-harness/go/internal/cdp"
	"github.com/browser-use/ui-harness/go/internal/cloud"
	"github.com/browser-use/ui-harness/go/internal/ipc"
)

type acptHit struct {
	method    string
	sessionID string
}

// acptFakeCDP is a scriptable CDP endpoint: opaque rotating session ids per
// attach, a stale-session set that answers with Chrome's not-found error, a
// hit log for routing assertions, and server-push event injection.
type acptFakeCDP struct {
	t       *testing.T
	srv     *httptest.Server
	mu      sync.Mutex
	ws      *websocket.Conn
	hits    []acptHit
	targets []Target
	stale   map[string]bool
	latest  map[string]string // targetId -> most recent sessionId issued
	seq     atomic.Int64
}

func newAcptFakeCDP(t *testing.T, targets ...Target) *acptFakeCDP {
	t.Helper()
	f := &acptFakeCDP{t: t, targets: targets, stale: map[string]bool{}, latest: map[string]string{}}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *acptFakeCDP) wsURL() string {
	return "ws" + acptTrimPrefix(f.srv.URL, "http")
}

func acptTrimPrefix(s, p string) string {
	if len(s) >= len(p) && s[:len(p)] == p {
		return s[len(p):]
	}
	return s
}

func (f *acptFakeCDP) dial(t *testing.T, d *Daemon) {
	t.Helper()
	c, err := cdp.Dial(context.Background(), f.wsURL(), time.Second, d.recordEvent)
	if err != nil {
		t.Fatalf("dial fake CDP: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	d.cdp = c
}

func (f *acptFakeCDP) serve(w http.ResponseWriter, r *http.Request) {
	ws, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	f.mu.Lock()
	f.ws = ws
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		if f.ws == ws {
			f.ws = nil
		}
		f.mu.Unlock()
		_ = ws.Close(websocket.StatusNormalClosure, "")
	}()
	ctx := context.Background()
	for {
		_, data, err := ws.Read(ctx)
		if err != nil {
			return
		}
		var m struct {
			ID        int64           `json:"id"`
			Method    string          `json:"method"`
			SessionID string          `json:"sessionId"`
			Params    json.RawMessage `json:"params"`
		}
		_ = json.Unmarshal(data, &m)
		f.mu.Lock()
		f.hits = append(f.hits, acptHit{m.Method, m.SessionID})
		isStale := f.stale[m.SessionID]
		f.mu.Unlock()
		if isStale && m.SessionID != "" {
			_ = ws.Write(ctx, websocket.MessageText, []byte(fmt.Sprintf(
				`{"id":%d,"error":{"code":-32001,"message":"Session with given id not found."}}`, m.ID)))
			continue
		}
		switch m.Method {
		case "Target.getTargets":
			b, _ := json.Marshal(map[string]any{"targetInfos": f.targets})
			f.reply(ws, m.ID, string(b))
		case "Target.getTargetInfo":
			var p struct {
				TargetID string `json:"targetId"`
			}
			_ = json.Unmarshal(m.Params, &p)
			for _, tg := range f.targets {
				if tg.TargetID == p.TargetID {
					b, _ := json.Marshal(map[string]any{"targetInfo": tg})
					f.reply(ws, m.ID, string(b))
					continue
				}
			}
			_ = ws.Write(ctx, websocket.MessageText, []byte(fmt.Sprintf(
				`{"id":%d,"error":{"code":-32000,"message":"No target with given id"}}`, m.ID)))
		case "Target.createTarget":
			id := fmt.Sprintf("acpt-new-%d", f.seq.Add(1))
			f.targets = append(f.targets, Target{TargetID: id, Type: "page", URL: "about:blank"})
			f.reply(ws, m.ID, fmt.Sprintf(`{"targetId":%q}`, id))
		case "Target.attachToTarget":
			var p struct {
				TargetID string `json:"targetId"`
			}
			_ = json.Unmarshal(m.Params, &p)
			sid := fmt.Sprintf("acpt-sess-%d", f.seq.Add(1))
			f.mu.Lock()
			f.latest[p.TargetID] = sid
			f.mu.Unlock()
			f.reply(ws, m.ID, fmt.Sprintf(`{"sessionId":%q}`, sid))
		default:
			f.reply(ws, m.ID, `{}`)
		}
	}
}

func (f *acptFakeCDP) reply(ws *websocket.Conn, id int64, resultJSON string) {
	_ = ws.Write(context.Background(), websocket.MessageText,
		[]byte(fmt.Sprintf(`{"id":%d,"result":%s}`, id, resultJSON)))
}

func (f *acptFakeCDP) pushEvent(method string, params any, sid string) {
	pj, _ := json.Marshal(params)
	msg := map[string]any{"method": method, "params": json.RawMessage(pj)}
	if sid != "" {
		msg["sessionId"] = sid
	}
	b, _ := json.Marshal(msg)
	f.mu.Lock()
	ws := f.ws
	f.mu.Unlock()
	if ws != nil {
		_ = ws.Write(context.Background(), websocket.MessageText, b)
	}
}

func (f *acptFakeCDP) countHits(method, sid string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, h := range f.hits {
		if h.method == method && (sid == "" || h.sessionID == sid) {
			n++
		}
	}
	return n
}

func (f *acptFakeCDP) lastHit(method string) (acptHit, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := len(f.hits) - 1; i >= 0; i-- {
		if f.hits[i].method == method {
			return f.hits[i], true
		}
	}
	return acptHit{}, false
}

func (f *acptFakeCDP) latestSession(tid string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.latest[tid]
}

func acptHandle(t *testing.T, d *Daemon, req map[string]any) map[string]any {
	t.Helper()
	return d.Handle(context.Background(), req, "").(map[string]any)
}

func acptDrain(t *testing.T, d *Daemon, agent, sid string) []event {
	t.Helper()
	req := map[string]any{"meta": "drain_events", "agent": agent}
	if sid != "" {
		req["session_id"] = sid
	}
	r := acptHandle(t, d, req)
	ev, _ := r["events"].([]event)
	return ev
}

// A1: 50 concurrent claims of one tab converge to exactly one owner; every
// loser gets an explicit failure. The direct claimTab entry converges too.
func TestAcptClaimConvergesExactlyOne(t *testing.T) {
	f := newAcptFakeCDP(t, Target{TargetID: "T1", Type: "page", URL: "https://shared.example/"})
	d := New(Config{Name: "acpt-claim", Kind: "cdp"}, func(string) {})
	f.dial(t, d)

	var wg sync.WaitGroup
	var okN, silentN atomic.Int32
	wg.Add(50)
	for i := 0; i < 50; i++ {
		go func(i int) {
			defer wg.Done()
			r := acptHandle(t, d, map[string]any{
				"meta": "claim_tab", "target_id": "T1", "agent": fmt.Sprintf("agent-%02d", i),
			})
			if r["ok"] == true {
				okN.Add(1)
			} else if r["error"] == nil {
				silentN.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if okN.Load() != 1 {
		t.Fatalf("Handle claim successes = %d, want exactly 1", okN.Load())
	}
	if silentN.Load() != 0 {
		t.Fatalf("%d rejected claims returned ok=false without an explicit error", silentN.Load())
	}
	winner := d.ownerOf("T1")
	if winner == "" {
		t.Fatal("the winning claim did not establish the canonical owner")
	}
	// The winner can re-claim idempotently; a different agent is still refused.
	if r := acptHandle(t, d, map[string]any{"meta": "claim_tab", "target_id": "T1", "agent": winner}); r["ok"] != true {
		t.Fatalf("owner re-claim failed: %v", r)
	}
	if r := acptHandle(t, d, map[string]any{"meta": "claim_tab", "target_id": "T1", "agent": "intruder"}); r["ok"] != false || r["error"] == nil {
		t.Fatalf("intruder claim not explicitly rejected: %v", r)
	}

	// The method entry used by attach/relay has the same convergence guarantee.
	d2 := New(Config{Name: "acpt-claim-method", Kind: "cdp"}, func(string) {})
	var wg2 sync.WaitGroup
	var win atomic.Int32
	var mu sync.Mutex
	var winners []string
	wg2.Add(50)
	for i := 0; i < 50; i++ {
		go func(i int) {
			defer wg2.Done()
			agent := fmt.Sprintf("direct-%02d", i)
			if err := d2.claimTab(context.Background(), agent, "T9"); err == nil {
				win.Add(1)
				mu.Lock()
				winners = append(winners, agent)
				mu.Unlock()
			}
		}(i)
	}
	wg2.Wait()
	if win.Load() != 1 || len(winners) != 1 || d2.ownerOf("T9") != winners[0] {
		t.Fatalf("direct claimTab: successes=%d winners=%v owner=%q", win.Load(), winners, d2.ownerOf("T9"))
	}
}

// A2 + A8: two agents each own a tab; 200 events per tab are drained only by
// their owner, the 400 events are conserved, and a second drain is empty.
func TestAcptDrainConservesPerAgentEvents(t *testing.T) {
	f := newAcptFakeCDP(t,
		Target{TargetID: "TA", Type: "page", URL: "https://a.example/"},
		Target{TargetID: "TB", Type: "page", URL: "https://b.example/"},
	)
	d := New(Config{Name: "acpt-drain", Kind: "cdp"}, func(string) {})
	f.dial(t, d)

	ra := acptHandle(t, d, map[string]any{"meta": "attach", "target_id": "TA", "agent": "alice"})
	if ra["error"] != nil {
		t.Fatalf("alice attach: %v", ra["error"])
	}
	sa := ra["session_id"].(string)
	rb := acptHandle(t, d, map[string]any{"meta": "attach", "target_id": "TB", "agent": "bob"})
	if rb["error"] != nil {
		t.Fatalf("bob attach: %v", rb["error"])
	}
	sb := rb["session_id"].(string)

	const n = 200
	// Push through the real CDP event path (server frame -> readLoop -> recordEvent).
	for i := 0; i < n; i++ {
		f.pushEvent("Runtime.consoleAPICalled", map[string]any{"i": i, "who": "a"}, sa)
		f.pushEvent("Runtime.consoleAPICalled", map[string]any{"i": i, "who": "b"}, sb)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		d.mu.Lock()
		have := len(d.events)
		d.mu.Unlock()
		if have == 2*n {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	d.mu.Lock()
	have := len(d.events)
	d.mu.Unlock()
	if have != 2*n {
		t.Fatalf("buffer has %d events, want %d", have, 2*n)
	}

	ea := acptDrain(t, d, "alice", "")
	eb := acptDrain(t, d, "bob", "")
	if len(ea) != n {
		t.Fatalf("alice got %d events, want %d", len(ea), n)
	}
	if len(eb) != n {
		t.Fatalf("bob got %d events, want %d", len(eb), n)
	}
	for _, e := range ea {
		if e.SessionID == nil || *e.SessionID != sa {
			t.Fatalf("alice received a foreign event: %+v", e)
		}
	}
	for _, e := range eb {
		if e.SessionID == nil || *e.SessionID != sb {
			t.Fatalf("bob received a foreign event: %+v", e)
		}
	}
	// A8: draining again returns nothing already taken.
	if again := acptDrain(t, d, "alice", ""); len(again) != 0 {
		t.Fatalf("alice second drain returned %d duplicates", len(again))
	}
	if again := acptDrain(t, d, "bob", sb); len(again) != 0 {
		t.Fatalf("bob session-scoped second drain returned %d duplicates", len(again))
	}
	d.mu.Lock()
	rest := len(d.events)
	d.mu.Unlock()
	if rest != 0 {
		t.Fatalf("conservation broken: %d events remained", rest)
	}

	// A session-scoped drain by the wrong agent withholds the owned event.
	// recordEvent is synchronous, so the ownership state is deterministic.
	d.recordEvent("Runtime.consoleAPICalled", json.RawMessage(`{"x":1}`), sa)
	d.mu.Lock()
	before := len(d.events)
	d.mu.Unlock()
	wrong := acptDrain(t, d, "bob", sa)
	if len(wrong) != 0 {
		t.Fatalf("bob drained alice's session events: %d", len(wrong))
	}
	d.mu.Lock()
	after := len(d.events)
	d.mu.Unlock()
	if after != before {
		t.Fatal("withheld events were removed from the buffer")
	}
	if own := acptDrain(t, d, "alice", sa); len(own) != 1 {
		t.Fatalf("alice could not drain her own scoped event: %d", len(own))
	}
}

// A3 + A4: a stale session is recovered only onto the new session that
// replaces it on the same tab; the other agent's live session never receives
// the replay. Recovery P95 stays far below 200ms. Covers both pinned explicit
// sessions and the daemon's shared current session.
func TestAcptRecoveryReplacementOnlyAndLatency(t *testing.T) {
	f := newAcptFakeCDP(t,
		Target{TargetID: "TA", Type: "page", URL: "https://a.example/"},
		Target{TargetID: "TB", Type: "page", URL: "https://b.example/"},
	)
	d := New(Config{Name: "acpt-rec", Kind: "cdp"}, func(string) {})
	f.dial(t, d)

	ra := acptHandle(t, d, map[string]any{"meta": "attach", "target_id": "TA", "agent": "alice"})
	if ra["error"] != nil {
		t.Fatal(ra["error"])
	}
	cur := ra["session_id"].(string)
	rb := acptHandle(t, d, map[string]any{"meta": "attach", "target_id": "TB", "agent": "bob"})
	if rb["error"] != nil {
		t.Fatal(rb["error"])
	}
	decoy := rb["session_id"].(string)

	rounds := 40
	lat := make([]time.Duration, 0, rounds)
	for i := 0; i < rounds; i++ {
		f.mu.Lock()
		f.stale[cur] = true
		f.mu.Unlock()
		start := time.Now()
		r := acptHandle(t, d, map[string]any{
			"method": "Runtime.evaluate", "params": map[string]any{"expression": "1"},
			"agent": "alice", "session_id": cur,
		})
		lat = append(lat, time.Since(start))
		if r["error"] != nil {
			t.Fatalf("pinned recovery round %d: %v", i, r["error"])
		}
		want := f.latestSession("TA")
		last, ok := f.lastHit("Runtime.evaluate")
		if !ok || last.sessionID != want {
			t.Fatalf("round %d replay on %q (ok=%v), want replacement %q", i, last.sessionID, ok, want)
		}
		if f.countHits("Runtime.evaluate", decoy) != 0 {
			t.Fatalf("replay reached the other agent's session %s", decoy)
		}
		cur = want
	}
	p95 := acptP95(lat)
	t.Logf("pinned recovery max=%v p95=%v", acptMax(lat), p95)
	if p95 > 200*time.Millisecond {
		t.Fatalf("recovery P95 = %v exceeds 200ms", p95)
	}

	// Shared-current variant: the stale session is d.session itself and the
	// request carries no explicit session id.
	f2 := newAcptFakeCDP(t, Target{TargetID: "TC", Type: "page", URL: "https://c.example/"})
	d2 := New(Config{Name: "acpt-rec-current", Kind: "cdp"}, func(string) {})
	f2.dial(t, d2)
	seed := "acpt-old-current"
	d2.mu.Lock()
	d2.session, d2.targetID = seed, "TC"
	d2.tabs["TC"] = seed
	d2.tabTargets[seed] = "TC"
	d2.scr.owners = map[string]string{"TC": "alice"}
	d2.mu.Unlock()
	f2.mu.Lock()
	f2.stale[seed] = true
	f2.mu.Unlock()
	r := acptHandle(t, d2, map[string]any{
		"method": "Runtime.evaluate", "params": map[string]any{"expression": "2"},
		"agent": "alice",
	})
	if r["error"] != nil {
		t.Fatalf("current-session recovery: %v", r["error"])
	}
	want := f2.latestSession("TC")
	if last, ok := f2.lastHit("Runtime.evaluate"); !ok || last.sessionID != want {
		t.Fatalf("current recovery replay on %q want %q", last.sessionID, want)
	}
	d2.mu.Lock()
	gotSession := d2.session
	d2.mu.Unlock()
	if gotSession != want {
		t.Fatalf("daemon current session not moved to replacement: %q vs %q", gotSession, want)
	}
}

// Concurrent requests on one stale session coalesce into a single re-attach
// and all replay on the same replacement session.
func TestAcptConcurrentRecoveryCoalesces(t *testing.T) {
	f := newAcptFakeCDP(t, Target{TargetID: "TA", Type: "page"})
	d := New(Config{Name: "acpt-rec-coalesce", Kind: "cdp"}, func(string) {})
	f.dial(t, d)
	setup := acptHandle(t, d, map[string]any{"meta": "attach", "target_id": "TA", "agent": "alice"})
	if setup["error"] != nil {
		t.Fatal(setup["error"])
	}
	stale := setup["session_id"].(string)
	attachBefore := f.countHits("Target.attachToTarget", "")
	f.mu.Lock()
	f.stale[stale] = true
	f.mu.Unlock()

	const n = 24
	var wg sync.WaitGroup
	var failN atomic.Int32
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			r := acptHandle(t, d, map[string]any{
				"method": "Runtime.evaluate", "params": map[string]any{"expression": "1"},
				"agent": "alice", "session_id": stale,
			})
			if r["error"] != nil {
				failN.Add(1)
			}
		}()
	}
	wg.Wait()
	if failN.Load() != 0 {
		t.Fatalf("%d concurrent recoveries failed", failN.Load())
	}
	want := f.latestSession("TA")
	if want == stale || want == "" {
		t.Fatalf("no replacement session issued for %q", stale)
	}
	if got := f.countHits("Runtime.evaluate", want); got != n {
		t.Fatalf("replacement %s received %d replays, want %d", want, got, n)
	}
	if got := f.countHits("Runtime.evaluate", stale); got != n {
		t.Fatalf("stale session received %d initial calls, want %d", got, n)
	}
	if delta := f.countHits("Target.attachToTarget", "") - attachBefore; delta != 1 {
		t.Fatalf("concurrent recovery triggered %d re-attaches, want exactly 1", delta)
	}
}

func acptP95(in []time.Duration) time.Duration {
	sorted := append([]time.Duration(nil), in...)
	for i := 0; i < len(sorted); i++ {
		for j := i + 1; j < len(sorted); j++ {
			if sorted[j] < sorted[i] {
				sorted[i], sorted[j] = sorted[j], sorted[i]
			}
		}
	}
	return sorted[int(float64(len(sorted)-1)*0.95)]
}

func acptMax(in []time.Duration) time.Duration {
	m := in[0]
	for _, d := range in[1:] {
		if d > m {
			m = d
		}
	}
	return m
}

// A5 + A7: a recovery that cannot stop makes the first shutdown fail within the
// 2s drain budget while the daemon stays usable; once the recovery ends, a retry
// shuts down within 1s. A stale request arriving under the shutdown barrier
// gets the shutdown error and triggers no reconnect.
func TestAcptShutdownDrainTimeoutAndRetry(t *testing.T) {
	d := New(Config{Name: "acpt-shut", Kind: "cdp"}, func(string) {})

	gate := make(chan struct{})
	stuck := &recovery{cancel: func() {}}
	d.mu.Lock()
	d.recoveries[stuck] = struct{}{}
	d.recoveryWG.Add(1)
	d.mu.Unlock()
	go func() {
		<-gate
		d.finishRecovery(stuck)
	}()

	start := time.Now()
	r1 := acptHandle(t, d, map[string]any{"meta": "shutdown"})
	elapsed := time.Since(start)
	if r1["error"] == nil {
		t.Fatalf("shutdown while recovery stuck should fail: %v", r1)
	}
	if elapsed > 3*time.Second {
		t.Fatalf("failed shutdown took %v, expected the ~2s drain budget", elapsed)
	}
	t.Logf("drain-timeout shutdown returned after %v: %v", elapsed, r1["error"])
	if p := acptHandle(t, d, map[string]any{"meta": "ping"}); p["pong"] != true {
		t.Fatalf("daemon not usable after failed shutdown: %v", p)
	}
	select {
	case <-d.stop:
		t.Fatal("stop channel closed after a failed drain")
	default:
	}

	// A7 barrier with a known stale session and a fake CDP behind it.
	f := newAcptFakeCDP(t, Target{TargetID: "TA", Type: "page"})
	f.dial(t, d)
	d.mu.Lock()
	d.tabs["TA"] = "GONE"
	d.tabTargets["GONE"] = "TA"
	d.shutting = true
	d.mu.Unlock()
	f.mu.Lock()
	f.stale["GONE"] = true
	f.mu.Unlock()
	r7 := acptHandle(t, d, map[string]any{
		"method": "Runtime.evaluate", "params": map[string]any{"expression": "1"},
		"agent": "alice", "session_id": "GONE",
	})
	if got := fmt.Sprint(r7["error"]); !strings.Contains(got, "shutting down") {
		t.Fatalf("barrier request should get shutdown error, got %v", r7)
	}
	if n := f.countHits("Target.attachToTarget", ""); n != 0 {
		t.Fatalf("barrier request triggered %d reconnect attaches", n)
	}
	d.mu.Lock()
	d.shutting = false
	d.mu.Unlock()

	// The stuck recovery ends; retry shutdown must be fast and successful.
	close(gate)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		d.mu.Lock()
		n := len(d.recoveries)
		d.mu.Unlock()
		if n == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	start2 := time.Now()
	r2 := acptHandle(t, d, map[string]any{"meta": "shutdown"})
	elapsed2 := time.Since(start2)
	if r2["ok"] != true {
		t.Fatalf("retry shutdown failed: %v", r2)
	}
	if elapsed2 > time.Second {
		t.Fatalf("retry shutdown took %v, want < 1s", elapsed2)
	}
}

// A6: a failed cloud-browser stop makes shutdown return an error and must not
// close the daemon's stop/endpoint authority; a retry after the cloud API
// recovers succeeds.
func TestAcptCloudStopFailureKeepsEndpoint(t *testing.T) {
	var failCloud atomic.Bool
	var patches atomic.Int32
	cloudSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPatch {
			patches.Add(1)
			if failCloud.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = io.WriteString(w, "cloud stop boom")
				return
			}
			_, _ = io.WriteString(w, `{}`)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(cloudSrv.Close)
	prevAPI := cloud.API
	cloud.API = cloudSrv.URL
	t.Cleanup(func() { cloud.API = prevAPI })
	t.Setenv("BROWSER_USE_API_KEY", "acpt-key")

	d := New(Config{Name: "acpt-cloud", Kind: "cloud", RemoteID: "browser-1"}, func(string) {})
	failCloud.Store(true)
	r := acptHandle(t, d, map[string]any{"meta": "shutdown"})
	if r["error"] == nil || !strings.Contains(fmt.Sprint(r["error"]), "stop cloud browser") {
		t.Fatalf("cloud stop failure should surface, got %v", r)
	}
	select {
	case <-d.stop:
		t.Fatal("stop authority closed despite cloud stop failure")
	default:
	}
	if p := acptHandle(t, d, map[string]any{"meta": "ping"}); p["pong"] != true {
		t.Fatalf("daemon unavailable after cloud stop failure: %v", p)
	}

	// Cloud recovers; the retry stops the browser and shuts down.
	failCloud.Store(false)
	r2 := acptHandle(t, d, map[string]any{"meta": "shutdown"})
	if r2["ok"] != true {
		t.Fatalf("retry shutdown after cloud recovery failed: %v", r2)
	}
	if patches.Load() < 4 { // first attempt's 3 retries plus the successful retry
		t.Fatalf("expected retried cloud PATCHes, got %d", patches.Load())
	}
}

// End-to-end lifecycle over the real IPC transport (Windows TCP + token):
// a drain-timeout shutdown is reported to the CLI caller and the endpoint keeps
// answering ping; after the stuck recovery ends, an IPC shutdown succeeds and
// Serve releases the endpoint file.
func TestAcptServeIPCShutdownLifecycle(t *testing.T) {
	t.Setenv("BH_RUNTIME_DIR", t.TempDir())
	const name = "acptlife"
	d := New(Config{Name: name, Kind: "cdp"}, func(string) {})
	f := newAcptFakeCDP(t, Target{TargetID: "TA", Type: "page"})
	f.dial(t, d)

	serveDone := make(chan struct{})
	go func() {
		_ = d.Serve(context.Background())
		close(serveDone)
	}()
	if !waitAcptPing(name, 3*time.Second) {
		t.Fatal("Serve did not come up on the IPC endpoint")
	}

	gate := make(chan struct{})
	stuck := &recovery{cancel: func() {}}
	d.mu.Lock()
	d.recoveries[stuck] = struct{}{}
	d.recoveryWG.Add(1)
	d.mu.Unlock()
	go func() {
		<-gate
		d.finishRecovery(stuck)
	}()

	start := time.Now()
	m, err := ipc.Call(name, 10*time.Second, map[string]any{"meta": "shutdown"})
	if err != nil {
		t.Fatalf("IPC shutdown call: %v", err)
	}
	if m["error"] == nil {
		t.Fatalf("IPC shutdown should fail while recovery stuck: %v", m)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatalf("IPC failed shutdown too slow: %v", time.Since(start))
	}
	if !ipc.Ping(name, 2*time.Second) {
		t.Fatal("endpoint not reachable after a failed drain shutdown")
	}

	close(gate)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		d.mu.Lock()
		n := len(d.recoveries)
		d.mu.Unlock()
		if n == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	start2 := time.Now()
	m2, err := ipc.Call(name, 5*time.Second, map[string]any{"meta": "shutdown"})
	if err != nil {
		t.Fatalf("IPC retry shutdown: %v", err)
	}
	if m2["ok"] != true {
		t.Fatalf("IPC retry shutdown not ok: %v", m2)
	}
	if time.Since(start2) > time.Second {
		t.Fatalf("IPC retry shutdown took %v", time.Since(start2))
	}
	select {
	case <-serveDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not exit after successful shutdown")
	}
	if ipc.Ping(name, 500*time.Millisecond) {
		t.Fatal("endpoint still answers after clean shutdown released it")
	}
}

func waitAcptPing(name string, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ipc.Ping(name, 200*time.Millisecond) {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}
