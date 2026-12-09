package server

// Regression coverage for reliable webhook delivery: increasing retry
// intervals, truthful getWebhookInfo accounting, error state lifecycle,
// address switching convergence, delete semantics, the 15 s / 200 msg/s
// budgets, race-clean concurrent setWebhook churn and prompt shutdown.
//
// Every helper and test carries the Hardening prefix so this file cannot
// collide with another test file added next to it.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// hardeningRecorder is a webhook receiver that records every request and can
// fail a prefix of attempts, block an in-flight handler and flip between
// failing and healthy at runtime.
type hardeningRecorder struct {
	t *testing.T

	srv *httptest.Server

	mu       sync.Mutex
	texts    []string // message text of every request, arrival order
	okTexts  []string // message text of requests answered 2xx, in order
	arrivals []time.Time

	requests  atomic.Int64
	oks       atomic.Int64
	failFirst atomic.Int64 // the first N requests are answered with failCode
	failCode  int

	// block, when non-nil, makes the handler record the request, signal
	// started and then wait on block before answering.
	block   chan struct{}
	started chan struct{}
}

func hardeningNewRecorder(t *testing.T, failFirst int64, failCode int) *hardeningRecorder {
	t.Helper()
	r := &hardeningRecorder{t: t, failCode: failCode}
	r.failFirst.Store(failFirst)
	r.srv = httptest.NewServer(http.HandlerFunc(r.handle))
	t.Cleanup(r.srv.Close)
	return r
}

func (r *hardeningRecorder) handle(w http.ResponseWriter, req *http.Request) {
	n := r.requests.Add(1)
	var upd struct {
		UpdateID int `json:"update_id"`
		Message  *struct {
			Text string `json:"text"`
		} `json:"message"`
	}
	_ = json.NewDecoder(req.Body).Decode(&upd)
	text := ""
	if upd.Message != nil {
		text = upd.Message.Text
	}
	now := time.Now()
	r.mu.Lock()
	r.texts = append(r.texts, text)
	r.arrivals = append(r.arrivals, now)
	r.mu.Unlock()

	if r.block != nil {
		select {
		case r.started <- struct{}{}:
		default:
		}
		<-r.block
	}

	if n <= r.failFirst.Load() {
		w.WriteHeader(r.failCode)
		return
	}
	r.mu.Lock()
	r.okTexts = append(r.okTexts, text)
	r.mu.Unlock()
	r.oks.Add(1)
	w.WriteHeader(http.StatusOK)
}

func (r *hardeningRecorder) snapshot() ([]string, []time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.texts...), append([]time.Time(nil), r.arrivals...)
}

func (r *hardeningRecorder) okSnapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.okTexts...)
}

func (r *hardeningRecorder) setAlwaysFailing(fail bool) {
	if fail {
		r.failFirst.Store(1 << 62)
	} else {
		r.failFirst.Store(0)
	}
}

func hardeningWait(t *testing.T, timeout time.Duration, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func hardeningInfo(t *testing.T, s *stand) map[string]any {
	t.Helper()
	status, body := s.call("getWebhookInfo", nil)
	if status != http.StatusOK {
		t.Fatalf("getWebhookInfo: status=%d body=%v", status, body)
	}
	return result(t, body)
}

func hardeningInfoPending(t *testing.T, s *stand) int {
	t.Helper()
	p, ok := hardeningInfo(t, s)["pending_update_count"].(float64)
	if !ok {
		t.Fatalf("pending_update_count missing: %v", hardeningInfo(t, s))
	}
	return int(p)
}

func hardeningInject(t *testing.T, s *stand, n int, prefix string) {
	t.Helper()
	for i := 0; i < n; i++ {
		s.fake.InjectMessage(IncomingMessage{Text: fmt.Sprintf("%s-%04d", prefix, i)})
	}
}

func hardeningWantTexts(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s-%04d", prefix, i)
	}
	return out
}

func hardeningPostForm(t *testing.T, target string, form url.Values) {
	t.Helper()
	resp, err := http.PostForm(target, form)
	if err != nil {
		t.Fatalf("POST %s: %v", target, err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST %s: %d", target, resp.StatusCode)
	}
}

// The backoff schedule itself is the contract for "increasing intervals":
// each failure doubles the pause until the cap.
func TestWebhookHardening_RetryDelaySchedule(t *testing.T) {
	if got := webhookRetryDelay(1); got != webhookRetryBase {
		t.Fatalf("delay(1)=%v, want base %v", got, webhookRetryBase)
	}
	for failures := 1; failures < 5; failures++ {
		if webhookRetryDelay(failures+1) <= webhookRetryDelay(failures) {
			t.Fatalf("delay not increasing at %d: %v -> %v", failures, webhookRetryDelay(failures), webhookRetryDelay(failures+1))
		}
	}
	for failures := 6; failures <= 50; failures++ {
		if got := webhookRetryDelay(failures); got != webhookRetryMax {
			t.Fatalf("delay(%d)=%v, want cap %v", failures, got, webhookRetryMax)
		}
	}
}

// A receiver that answers 500 for the first attempts is retried at growing
// intervals; getWebhookInfo reports the error and the one-item backlog; after
// the receiver recovers the update is delivered exactly once and the error
// fields disappear.
func TestWebhookHardening_RetryBackoffAndErrorLifecycle(t *testing.T) {
	recv := hardeningNewRecorder(t, 1<<62, http.StatusInternalServerError)
	s := newStand(t, Options{})
	if status, body := s.call("setWebhook", url.Values{"url": {recv.srv.URL}}); status != http.StatusOK {
		t.Fatalf("setWebhook: %d %v", status, body)
	}
	s.fake.InjectMessage(IncomingMessage{Text: "backoff-me"})

	hardeningWait(t, 8*time.Second, "five failing attempts", func() bool { return recv.requests.Load() >= 5 })
	_, arrivals := recv.snapshot()
	if len(arrivals) < 5 {
		t.Fatalf("only %d arrivals", len(arrivals))
	}
	gaps := make([]time.Duration, len(arrivals)-1)
	for i := range gaps {
		gaps[i] = arrivals[i+1].Sub(arrivals[i])
	}
	t.Logf("observed retry gaps: %v", gaps)
	for i := 1; i < len(gaps); i++ {
		if gaps[i] < gaps[i-1]-50*time.Millisecond {
			t.Fatalf("retry intervals not increasing: gaps=%v", gaps)
		}
	}
	if gaps[len(gaps)-1] <= 2*gaps[0] {
		t.Fatalf("expected exponential growth, gaps=%v", gaps)
	}

	hardeningWait(t, 2*time.Second, "last_error appears", func() bool {
		info := hardeningInfo(t, s)
		_, hasDate := info["last_error_date"]
		msg, _ := info["last_error_message"].(string)
		return hasDate && msg != ""
	})
	if pending := hardeningInfoPending(t, s); pending != 1 {
		t.Fatalf("pending during retry = %d, want 1", pending)
	}
	if msg, _ := hardeningInfo(t, s)["last_error_message"].(string); !strings.Contains(msg, "500") {
		t.Fatalf("last_error_message = %q, want a 500 diagnostic", msg)
	}

	// Recover: every later request is accepted.
	recv.setAlwaysFailing(false)
	hardeningWait(t, 6*time.Second, "recovery delivery", func() bool { return recv.oks.Load() >= 1 })
	hardeningWait(t, 3*time.Second, "last_error cleared and queue drained", func() bool {
		info := hardeningInfo(t, s)
		_, hasDate := info["last_error_date"]
		return !hasDate && hardeningInfoPending(t, s) == 0
	})
	if got := recv.okSnapshot(); !reflect.DeepEqual(got, []string{"backoff-me"}) {
		t.Fatalf("successful deliveries = %v, want exactly [backoff-me]", got)
	}
}

// A connection failure (dial refused / transport error) follows the same
// retry-and-clear path as a non-2xx response.
func TestWebhookHardening_ConnectionFailureRetriesThenClears(t *testing.T) {
	recv := hardeningNewRecorder(t, 0, http.StatusOK)
	var dialFailures atomic.Int32
	transport := &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		if dialFailures.Add(1) <= 3 {
			return nil, errors.New("simulated connection refused")
		}
		return (&net.Dialer{}).DialContext(ctx, network, recv.srv.Listener.Addr().String())
	}}
	defer transport.CloseIdleConnections()
	s := newStand(t, Options{HTTPClient: &http.Client{Transport: transport, Timeout: 5 * time.Second}})
	if status, body := s.call("setWebhook", url.Values{"url": {recv.srv.URL}}); status != http.StatusOK {
		t.Fatalf("setWebhook: %d %v", status, body)
	}
	s.fake.InjectMessage(IncomingMessage{Text: "dial-fail"})
	hardeningWait(t, 6*time.Second, "delivery after dial failures", func() bool { return recv.oks.Load() >= 1 })
	hardeningWait(t, 3*time.Second, "error cleared", func() bool {
		_, hasDate := hardeningInfo(t, s)["last_error_date"]
		return !hasDate && hardeningInfoPending(t, s) == 0
	})
	if dialFailures.Load() < 4 {
		t.Fatalf("dial attempts = %d, want at least 4 (3 failures then success)", dialFailures.Load())
	}
}

// During a sustained failure of a multi-update backlog the pending count is
// the real queue length at every sample.
func TestWebhookHardening_PendingCountTruthfulDuringRetry(t *testing.T) {
	recv := hardeningNewRecorder(t, 1<<62, http.StatusInternalServerError)
	s := newStand(t, Options{})
	s.call("setWebhook", url.Values{"url": {recv.srv.URL}})
	const n = 7
	hardeningInject(t, s, n, "count")
	hardeningWait(t, 3*time.Second, "retry started", func() bool { return recv.requests.Load() >= 1 })
	hardeningWait(t, 2*time.Second, "last_error recorded", func() bool {
		_, ok := hardeningInfo(t, s)["last_error_date"]
		return ok
	})
	for i := 0; i < 5; i++ {
		info := hardeningInfo(t, s)
		if pending := int(info["pending_update_count"].(float64)); pending != n {
			t.Fatalf("sample %d: pending=%d, want %d", i, pending, n)
		}
		if _, ok := info["last_error_date"]; !ok {
			t.Fatal("last_error_date missing while deliveries fail")
		}
		time.Sleep(80 * time.Millisecond)
	}
}

// deleteWebhook stops all delivery but leaves the backlog queryable and
// deliverable to a later webhook.
func TestWebhookHardening_DeleteStopsDeliveryAndKeepsBacklog(t *testing.T) {
	recv := hardeningNewRecorder(t, 1<<62, http.StatusServiceUnavailable)
	s := newStand(t, Options{})
	if status, body := s.call("setWebhook", url.Values{"url": {recv.srv.URL}}); status != http.StatusOK {
		t.Fatalf("setWebhook: %d %v", status, body)
	}
	const n = 5
	hardeningInject(t, s, n, "keep")
	hardeningWait(t, 3*time.Second, "delivery attempts", func() bool { return recv.requests.Load() >= 1 })

	status, body := s.call("deleteWebhook", nil)
	if status != http.StatusOK {
		t.Fatalf("deleteWebhook: %d %v", status, body)
	}
	info := hardeningInfo(t, s)
	if info["url"] != "" {
		t.Fatalf("url after delete = %v, want empty", info["url"])
	}
	if pending := int(info["pending_update_count"].(float64)); pending != n {
		t.Fatalf("pending after delete = %d, want retained backlog %d", pending, n)
	}
	before := recv.requests.Load()
	time.Sleep(400 * time.Millisecond)
	if after := recv.requests.Load(); after != before {
		t.Fatalf("delivery continued after delete: requests %d -> %d", before, after)
	}

	recv2 := hardeningNewRecorder(t, 0, http.StatusOK)
	if status, body := s.call("setWebhook", url.Values{"url": {recv2.srv.URL}}); status != http.StatusOK {
		t.Fatalf("re-setWebhook: %d %v", status, body)
	}
	hardeningWait(t, 5*time.Second, "retained backlog delivered", func() bool { return recv2.oks.Load() == n })
	if got := recv2.okSnapshot(); !reflect.DeepEqual(got, hardeningWantTexts("keep", n)) {
		t.Fatalf("redelivered order = %v, want %v", got, hardeningWantTexts("keep", n))
	}
}

// Switching A -> B while A is stuck on the head: A only ever saw the head and
// goes quiet after the switch; B takes the whole backlog from the head in
// order, each update once.
func TestWebhookHardening_SwitchConvergesFromHeadInOrder(t *testing.T) {
	a := hardeningNewRecorder(t, 1<<62, http.StatusInternalServerError)
	b := hardeningNewRecorder(t, 0, http.StatusOK)
	s := newStand(t, Options{})
	if status, body := s.call("setWebhook", url.Values{"url": {a.srv.URL}}); status != http.StatusOK {
		t.Fatalf("set A: %d %v", status, body)
	}
	const n = 25
	hardeningInject(t, s, n, "switch")
	hardeningWait(t, 3*time.Second, "A retries the head", func() bool { return a.requests.Load() >= 2 })
	if texts, _ := a.snapshot(); len(texts) > 0 {
		for _, txt := range texts {
			if txt != "switch-0000" {
				t.Fatalf("A must only receive the head update, got %q in %v", txt, texts)
			}
		}
	}

	if status, body := s.call("setWebhook", url.Values{"url": {b.srv.URL}}); status != http.StatusOK {
		t.Fatalf("switch to B: %d %v", status, body)
	}
	aAfterSwitch := a.requests.Load()
	hardeningWait(t, 10*time.Second, "B receives the full backlog", func() bool { return b.oks.Load() == n })
	if got := b.okSnapshot(); !reflect.DeepEqual(got, hardeningWantTexts("switch", n)) {
		t.Fatalf("B delivery order = %v, want %v", got, hardeningWantTexts("switch", n))
	}
	counts := map[string]int{}
	for _, txt := range b.okSnapshot() {
		counts[txt]++
	}
	for txt, c := range counts {
		if c != 1 {
			t.Fatalf("update %q delivered to B %d times", txt, c)
		}
	}
	time.Sleep(400 * time.Millisecond)
	if a.requests.Load() != aAfterSwitch {
		texts, _ := a.snapshot()
		t.Fatalf("A received updates after the switch: %d -> %d, texts=%v", aAfterSwitch, a.requests.Load(), texts)
	}
}

// A switch while the old request is in flight cancels that attempt and the new
// address receives the head from the start.
func TestWebhookHardening_SwitchCancelsInFlightDelivery(t *testing.T) {
	a := hardeningNewRecorder(t, 0, http.StatusOK)
	a.block = make(chan struct{})
	a.started = make(chan struct{}, 1)
	b := hardeningNewRecorder(t, 0, http.StatusOK)
	s := newStand(t, Options{})
	if status, body := s.call("setWebhook", url.Values{"url": {a.srv.URL}}); status != http.StatusOK {
		t.Fatalf("set A: %d %v", status, body)
	}
	s.fake.InjectMessage(IncomingMessage{Text: "inflight-head"})
	select {
	case <-a.started:
	case <-time.After(2 * time.Second):
		t.Fatal("A never received the in-flight delivery")
	}
	if status, body := s.call("setWebhook", url.Values{"url": {b.srv.URL}}); status != http.StatusOK {
		t.Fatalf("switch to B: %d %v", status, body)
	}
	hardeningWait(t, 5*time.Second, "B gets the head", func() bool { return b.oks.Load() == 1 })
	if got := b.okSnapshot(); !reflect.DeepEqual(got, []string{"inflight-head"}) {
		t.Fatalf("B got %v", got)
	}
	close(a.block) // release A's held handler; its client has gone away
}

// The headline budget: 1000 queued updates, receiver fails its first three
// requests (all retries of the head), then recovers. Everything must finish
// within 15 s, in order, with exactly 1003 requests.
func TestWebhookHardening_Backlog1000RecoversAfterThreeFailures(t *testing.T) {
	recv := hardeningNewRecorder(t, 3, http.StatusInternalServerError)
	s := newStand(t, Options{})
	if status, body := s.call("setWebhook", url.Values{"url": {recv.srv.URL}}); status != http.StatusOK {
		t.Fatalf("setWebhook: %d %v", status, body)
	}
	const n = 1000
	start := time.Now()
	hardeningInject(t, s, n, "bulk")
	hardeningWait(t, 15*time.Second, "all 1000 deliveries", func() bool { return recv.oks.Load() == n })
	elapsed := time.Since(start)
	t.Logf("1000 backlog, 3 leading failures: %v total, %.0f updates/s", elapsed, float64(n)/elapsed.Seconds())
	if elapsed > 15*time.Second {
		t.Fatalf("total delivery took %v, budget is 15 s", elapsed)
	}
	if got := recv.okSnapshot(); !reflect.DeepEqual(got, hardeningWantTexts("bulk", n)) {
		if len(got) != n {
			t.Fatalf("successful deliveries = %d, want %d", len(got), n)
		}
		for i, txt := range got {
			if want := fmt.Sprintf("bulk-%04d", i); txt != want {
				t.Fatalf("order mismatch at %d: got %q want %q", i, txt, want)
			}
		}
	}
	if total := recv.requests.Load(); total != n+3 {
		t.Fatalf("total requests = %d, want %d (3 failed head attempts + %d successes)", total, n+3, n)
	}
}

// A healthy receiver must sustain at least 200 updates/s.
func TestWebhookHardening_ThroughputAtLeast200PerSecond(t *testing.T) {
	recv := hardeningNewRecorder(t, 0, http.StatusOK)
	s := newStand(t, Options{})
	if status, body := s.call("setWebhook", url.Values{"url": {recv.srv.URL}}); status != http.StatusOK {
		t.Fatalf("setWebhook: %d %v", status, body)
	}
	const n = 500
	start := time.Now()
	hardeningInject(t, s, n, "rate")
	hardeningWait(t, 10*time.Second, "throughput batch", func() bool { return recv.oks.Load() == n })
	elapsed := time.Since(start)
	rate := float64(n) / elapsed.Seconds()
	t.Logf("throughput: %d updates in %v = %.0f/s", n, elapsed, rate)
	if rate < 200 {
		t.Fatalf("throughput %.0f updates/s is below the 200/s requirement (elapsed=%v)", rate, elapsed)
	}
}

// Bounded but aggressive concurrent setWebhook churn against two healthy
// receivers, plus concurrent getWebhookInfo readers, must stay race-free (run
// with -race), drain the queue and deliver every update.
func TestWebhookHardening_ConcurrentSwitchAndInfoRace(t *testing.T) {
	recvA := hardeningNewRecorder(t, 0, http.StatusOK)
	recvB := hardeningNewRecorder(t, 0, http.StatusOK)
	s := newStand(t, Options{})
	hardeningPostForm(t, s.srv.URL+"/bot123456:TOKEN/setWebhook", url.Values{"url": {recvA.srv.URL}})
	const n = 300
	hardeningInject(t, s, n, "churn")

	var switchers sync.WaitGroup
	for g := 0; g < 6; g++ {
		switchers.Add(1)
		go func(g int) {
			defer switchers.Done()
			for i := 0; i < 20; i++ {
				target := recvA.srv.URL
				if (g+i)%2 == 1 {
					target = recvB.srv.URL
				}
				resp, err := http.PostForm(s.srv.URL+"/bot123456:TOKEN/setWebhook", url.Values{"url": {target}})
				if err == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				}
			}
		}(g)
	}

	stopReaders := make(chan struct{})
	var readers sync.WaitGroup
	readers.Add(1)
	go func() {
		defer readers.Done()
		for {
			select {
			case <-stopReaders:
				return
			default:
			}
			resp, err := http.PostForm(s.srv.URL+"/bot123456:TOKEN/getWebhookInfo", nil)
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}
		}
	}()

	switchers.Wait()
	close(stopReaders)
	readers.Wait()

	hardeningWait(t, 15*time.Second, "queue drains after churn", func() bool { return s.fake.PendingUpdates() == 0 })
	seen := map[string]int{}
	for _, r := range []*hardeningRecorder{recvA, recvB} {
		for _, txt := range r.okSnapshot() {
			seen[txt]++
		}
	}
	missing, maxDup, total := 0, 0, 0
	for i := 0; i < n; i++ {
		c := seen[fmt.Sprintf("churn-%04d", i)]
		total += c
		if c == 0 {
			missing++
		}
		if c > maxDup {
			maxDup = c
		}
	}
	t.Logf("churn delivery union: total confirmed=%d missing=%d max per-update count=%d", total, missing, maxDup)
	if missing != 0 {
		t.Fatalf("%d updates were never delivered during concurrent switching", missing)
	}
	if pending := s.fake.PendingUpdates(); pending != 0 {
		t.Fatalf("pending=%d after churn", pending)
	}
}

// A sustained fast-failing receiver must not busy-loop: the exponential
// schedule keeps attempt count low even over a full second.
func TestWebhookHardening_BackoffDoesNotBusyLoop(t *testing.T) {
	recv := hardeningNewRecorder(t, 1<<62, http.StatusInternalServerError)
	s := newStand(t, Options{})
	s.call("setWebhook", url.Values{"url": {recv.srv.URL}})
	s.fake.InjectMessage(IncomingMessage{Text: "spin"})
	hardeningWait(t, 2*time.Second, "first attempt", func() bool { return recv.requests.Load() >= 1 })
	start := recv.requests.Load()
	time.Sleep(time.Second)
	if got := recv.requests.Load() - start; got > 12 {
		t.Fatalf("fast-failing receiver saw %d attempts in one second; backoff is not throttling", got)
	}
}

// Closing the Server while a delivery request is blocked in the receiver must
// cancel it and let Close return within 2 s; the delivery goroutine must be
// gone afterwards.
func TestWebhookHardening_CloseInFlightExitsWithinTwoSeconds(t *testing.T) {
	recv := hardeningNewRecorder(t, 0, http.StatusOK)
	recv.block = make(chan struct{})
	recv.started = make(chan struct{}, 1)
	s := newStand(t, Options{})
	hardeningPostForm(t, s.srv.URL+"/bot123456:TOKEN/setWebhook", url.Values{"url": {recv.srv.URL}})
	s.fake.InjectMessage(IncomingMessage{Text: "shutdown"})
	select {
	case <-recv.started:
	case <-time.After(2 * time.Second):
		t.Fatal("receiver never received the in-flight delivery")
	}

	closed := make(chan struct{})
	go func() {
		s.fake.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		close(recv.block)
		t.Fatal("Server.Close did not return within 2 s while a delivery was in flight")
	}
	close(recv.block)

	hardeningWait(t, 2*time.Second, "deliverWebhooks goroutine to exit", func() bool {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		return !strings.Contains(string(buf[:n]), "deliverWebhooks")
	})
}
