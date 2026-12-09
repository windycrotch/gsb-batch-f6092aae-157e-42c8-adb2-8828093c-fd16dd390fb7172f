package cmd

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/wujunwei928/parse-video/parser"
)

// ---------- concurrencyGate 单元测试 ----------

func TestConcurrentGateAcquireReleaseAndReclaim(t *testing.T) {
	gate := newConcurrencyGate(2, time.Second)

	rel1, ok := gate.TryAcquire("1.1.1.1")
	if !ok {
		t.Fatal("首个槽位应准入")
	}
	rel2, ok := gate.TryAcquire("1.1.1.1")
	if !ok {
		t.Fatal("第二个槽位应准入（上限 2）")
	}
	if _, ok := gate.TryAcquire("1.1.1.1"); ok {
		t.Fatal("达到上限后第三个请求应被立即拒绝")
	}
	if gate.ActiveFor("1.1.1.1") != 2 {
		t.Fatalf("在途计数应为 2，实际 %d", gate.ActiveFor("1.1.1.1"))
	}
	if gate.TrackedIPs() != 1 {
		t.Fatalf("应只有 1 个受跟踪 IP，实际 %d", gate.TrackedIPs())
	}

	rel1()
	if gate.ActiveFor("1.1.1.1") != 1 || gate.TrackedIPs() != 1 {
		t.Fatalf("释放一个后计数应为 1/1 个 IP，实际 active=%d ips=%d",
			gate.ActiveFor("1.1.1.1"), gate.TrackedIPs())
	}
	// 释放后额度回收，新请求可立即准入（不排队）。
	rel3, ok := gate.TryAcquire("1.1.1.1")
	if !ok {
		t.Fatal("释放槽位后应能再次准入")
	}
	rel3()
	rel2()

	if gate.ActiveFor("1.1.1.1") != 0 {
		t.Fatalf("全部释放后计数应为 0，实际 %d", gate.ActiveFor("1.1.1.1"))
	}
	if gate.TrackedIPs() != 0 {
		t.Fatalf("计数归零后 IP 键应被删除（可回收），仍有 %d 个历史 IP", gate.TrackedIPs())
	}
	if gate.ActiveTotal() != 0 {
		t.Fatalf("全局在途数应归零，实际 %d", gate.ActiveTotal())
	}
}

func TestConcurrentGatePerIPIsolation(t *testing.T) {
	gate := newConcurrencyGate(1, time.Second)

	relA, ok := gate.TryAcquire("1.1.1.1")
	if !ok {
		t.Fatal("IP A 应准入")
	}
	if _, ok := gate.TryAcquire("1.1.1.1"); ok {
		t.Fatal("IP A 达到上限后应拒绝")
	}
	// IP B 不受 IP A 饱和影响。
	relB, ok := gate.TryAcquire("2.2.2.2")
	if !ok {
		t.Fatal("IP B 应独立准入，不受 IP A 限流影响")
	}
	if _, ok := gate.TryAcquire("2.2.2.2"); ok {
		t.Fatal("IP B 达到自己的上限后也应拒绝")
	}
	if gate.TrackedIPs() != 2 {
		t.Fatalf("应隔离跟踪两个 IP，实际 %d", gate.TrackedIPs())
	}
	relA()
	if gate.TrackedIPs() != 1 || gate.ActiveFor("2.2.2.2") != 1 {
		t.Fatal("释放 A 不应影响 B 的计数")
	}
	relB()
	if gate.TrackedIPs() != 0 {
		t.Fatal("全部释放后所有 IP 键应回收")
	}
}

func TestConcurrentGateRetryAfter(t *testing.T) {
	cases := []struct {
		d        time.Duration
		expected int
	}{
		{time.Second, 1},
		{1500 * time.Millisecond, 2},
		{3 * time.Second, 3},
		{50 * time.Millisecond, 1}, // 小于 1 秒向上取整到 1
		{0, 1},                     // 零值使用默认 1s
	}
	for _, tc := range cases {
		gate := newConcurrencyGate(1, tc.d)
		if got := gate.RetryAfterSeconds(); got != tc.expected {
			t.Errorf("retryAfter=%v: RetryAfterSeconds=%d, 期望 %d", tc.d, got, tc.expected)
		}
	}
}

// ---------- 中间件行为测试 ----------

type waveResult struct {
	code       int
	body       string
	dur        time.Duration
	retryAfter string
}

// TestConcurrentAdmissionRejectsExcessImmediately 验证 A1：同一 IP 超过并发
// 上限的请求立即得到 429 + RATE_LIMITED + Retry-After，且不排队等待。
func TestConcurrentAdmissionRejectsExcessImmediately(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const ip = "203.0.113.10"
	gate := newConcurrencyGate(2, time.Second)
	drain := newDrainCoordinator(time.Hour)
	t.Cleanup(drain.Stop)

	r := gin.New()
	r.Use(parseAdmissionMiddleware(drain, gate))
	r.GET("/api/v1/parse", v1ParseURLHandler)

	entered := make(chan struct{}, 4)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseAll()

	oldShare := parseVideoShareURL
	parseVideoShareURL = func(ctx context.Context, _ string) (*parser.VideoParseInfo, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-release:
			return &parser.VideoParseInfo{Title: "ok"}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	t.Cleanup(func() { parseVideoShareURL = oldShare })

	const total = 4
	results := make(chan waveResult, total)
	var wg sync.WaitGroup
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/api/v1/parse?url=https://v.douyin.com/test/", nil)
			req.RemoteAddr = ip + ":5000"
			start := time.Now()
			r.ServeHTTP(w, req)
			results <- waveResult{
				code:       w.Code,
				body:       w.Body.String(),
				dur:        time.Since(start),
				retryAfter: w.Header().Get("Retry-After"),
			}
		}()
	}

	// 等待两个准入请求进入解析（占满 cap=2）。
	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("准入请求未进入上游解析")
		}
	}

	// 另外两个请求必须已经/即将快速返回 429。
	var rejected []waveResult
	for len(rejected) < 2 {
		select {
		case res := <-results:
			if res.code != http.StatusTooManyRequests {
				t.Fatalf("超额请求应返回 429，实际 %d，body=%s", res.code, res.body)
			}
			if !strings.Contains(res.body, ErrRateLimited) {
				t.Fatalf("应包含错误码 %s，body=%s", ErrRateLimited, res.body)
			}
			if res.retryAfter != "1" {
				t.Fatalf("Retry-After 应为 1，实际 %q", res.retryAfter)
			}
			if res.dur > 200*time.Millisecond {
				t.Errorf("限流响应耗时 %s 过长（应立即返回，不排队）", res.dur)
			}
			rejected = append(rejected, res)
		case <-time.After(5 * time.Second):
			t.Fatalf("未收到足够的限流响应，已收到 %d", len(rejected))
		}
	}

	if gate.ActiveFor(ip) != 2 {
		t.Fatalf("两个在途请求应仍占用槽位，实际 %d", gate.ActiveFor(ip))
	}

	// 释放在途请求，它们应正常返回 200；随后计数回收。
	releaseAll()
	deadline := time.Now().Add(5 * time.Second)
	admitted := 0
	for admitted < 2 {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatal("等待准入请求完成超时")
		}
		select {
		case res := <-results:
			if res.code != http.StatusOK {
				t.Fatalf("释放后在途请求应返回 200，实际 %d body=%s", res.code, res.body)
			}
			if !strings.Contains(res.body, `"status":"success"`) {
				t.Fatalf("应返回成功响应，body=%s", res.body)
			}
			admitted++
		case <-time.After(remaining):
			t.Fatal("等待准入请求结果超时")
		}
	}
	wg.Wait()

	if gate.TrackedIPs() != 0 || gate.ActiveTotal() != 0 {
		t.Fatalf("请求全部结束后计数应回收: trackedIPs=%d active=%d", gate.TrackedIPs(), gate.ActiveTotal())
	}
}

// TestConcurrentAdmissionIPIsolationOverHTTP 验证 A7：一个 IP 占满并发额度
// 并长时间挂起时，另一个 IP 的请求不受影响、正常处理。
func TestConcurrentAdmissionIPIsolationOverHTTP(t *testing.T) {
	gin.SetMode(gin.TestMode)
	gate := newConcurrencyGate(1, time.Second)
	drain := newDrainCoordinator(time.Hour)
	t.Cleanup(drain.Stop)

	enteredA := make(chan struct{})
	blockA := make(chan struct{})
	r := gin.New()
	r.Use(parseAdmissionMiddleware(drain, gate))
	r.GET("/parse", func(c *gin.Context) {
		if clientSourceIP(c) == "1.1.1.1" {
			close(enteredA)
			<-blockA
			c.String(http.StatusOK, "A-done")
			return
		}
		time.Sleep(40 * time.Millisecond) // 模拟正常上游耗时
		c.String(http.StatusOK, "B-done")
	})

	// IP A：占满唯一槽位并挂起。
	wA := httptest.NewRecorder()
	reqA := httptest.NewRequest(http.MethodGet, "/parse", nil)
	reqA.RemoteAddr = "1.1.1.1:1000"
	doneA := make(chan struct{})
	go func() { r.ServeHTTP(wA, reqA); close(doneA) }()
	select {
	case <-enteredA:
	case <-time.After(5 * time.Second):
		t.Fatal("IP A 请求未进入 handler")
	}

	// IP A 的第二个并发请求被限流。
	wA2 := httptest.NewRecorder()
	reqA2 := httptest.NewRequest(http.MethodGet, "/parse", nil)
	reqA2.RemoteAddr = "1.1.1.1:1001"
	r.ServeHTTP(wA2, reqA2)
	if wA2.Code != http.StatusTooManyRequests {
		t.Fatalf("IP A 第二个并发请求应 429，实际 %d", wA2.Code)
	}

	// IP B：独立额度，正常返回（耗时约 40ms，证明没有被 A 排队阻塞）。
	wB := httptest.NewRecorder()
	reqB := httptest.NewRequest(http.MethodGet, "/parse", nil)
	reqB.RemoteAddr = "2.2.2.2:2000"
	start := time.Now()
	r.ServeHTTP(wB, reqB)
	elapsedB := time.Since(start)
	if wB.Code != http.StatusOK || wB.Body.String() != "B-done" {
		t.Fatalf("IP B 应正常返回 200，实际 %d %s", wB.Code, wB.Body.String())
	}
	if elapsedB < 30*time.Millisecond {
		t.Fatalf("IP B 应实际执行处理（约 40ms），仅耗时 %s，可能被错误短路", elapsedB)
	}
	if gate.ActiveFor("1.1.1.1") != 1 || gate.ActiveFor("2.2.2.2") != 0 {
		t.Fatalf("隔离计数错误: A=%d B=%d", gate.ActiveFor("1.1.1.1"), gate.ActiveFor("2.2.2.2"))
	}

	close(blockA)
	select {
	case <-doneA:
	case <-time.After(5 * time.Second):
		t.Fatal("IP A 请求未在释放后结束")
	}
	if wA.Code != http.StatusOK || wA.Body.String() != "A-done" {
		t.Fatalf("IP A 释放后应返回 200，实际 %d %s", wA.Code, wA.Body.String())
	}
	if gate.TrackedIPs() != 0 {
		t.Fatalf("全部结束后 IP 计数应回收，剩余 %d 个 IP", gate.TrackedIPs())
	}
}

// ---------- 停机排空测试 ----------

// TestShutdownDrainGuardAndAuxEndpoints 验证 A4：进入排空后解析请求被明确
// 拒绝（503 + SERVICE_SHUTTING_DOWN + Retry-After），而健康检查、平台列表、
// 静态资源仍 200 可用。
func TestShutdownDrainGuardAndAuxEndpoints(t *testing.T) {
	gin.SetMode(gin.TestMode)

	origStatic := staticFS
	staticFS = fstest.MapFS{
		"css/base.css": {Data: []byte("body{color:#000}")},
	}
	t.Cleanup(func() { staticFS = origStatic })

	r, comps := newServeEngine(serveConfig{
		Addr:                ":0",
		RateLimitRPM:        100000,
		MaxConcurrencyPerIP: 8,
		DrainWindow:         time.Hour, // 测试中手动 Begin，不等待窗口
	})
	t.Cleanup(comps.drain.Stop)
	t.Cleanup(comps.limiter.Stop)
	comps.drain.Begin()

	// 解析请求：503 明确失败。
	wParse := httptest.NewRecorder()
	reqParse := httptest.NewRequest(http.MethodGet,
		"/api/v1/parse?url="+url.QueryEscape("https://v.douyin.com/x/"), nil)
	r.ServeHTTP(wParse, reqParse)
	if wParse.Code != http.StatusServiceUnavailable {
		t.Fatalf("排空期间新解析请求应返回 503，实际 %d body=%s", wParse.Code, wParse.Body.String())
	}
	if !strings.Contains(wParse.Body.String(), ErrServiceShuttingDown) {
		t.Errorf("应包含错误码 %s，body=%s", ErrServiceShuttingDown, wParse.Body.String())
	}
	if wParse.Header().Get("Retry-After") == "" {
		t.Error("503 响应应携带 Retry-After")
	}

	// 健康检查：200，且暴露 draining=true 与并发观测字段。
	wHealth := httptest.NewRecorder()
	r.ServeHTTP(wHealth, httptest.NewRequest(http.MethodGet, "/api/v1/health", nil))
	if wHealth.Code != http.StatusOK {
		t.Fatalf("排空期间健康检查应 200，实际 %d", wHealth.Code)
	}
	healthBody := wHealth.Body.String()
	if !strings.Contains(healthBody, `"status":"ok"`) {
		t.Errorf("健康状态应为 ok，body=%s", healthBody)
	}
	if !strings.Contains(healthBody, `"draining":true`) {
		t.Errorf("健康检查应报告 draining=true，body=%s", healthBody)
	}
	if !strings.Contains(healthBody, `"max_per_ip":8`) {
		t.Errorf("健康检查应包含并发准入配置，body=%s", healthBody)
	}

	// 平台列表：200。
	wPlatforms := httptest.NewRecorder()
	r.ServeHTTP(wPlatforms, httptest.NewRequest(http.MethodGet, "/api/v1/platforms", nil))
	if wPlatforms.Code != http.StatusOK {
		t.Errorf("排空期间平台列表应 200，实际 %d", wPlatforms.Code)
	}

	// 静态资源：200 且 MIME 正确，不受并发准入限制。
	wStatic := httptest.NewRecorder()
	r.ServeHTTP(wStatic, httptest.NewRequest(http.MethodGet, "/static/css/base.css", nil))
	if wStatic.Code != http.StatusOK {
		t.Errorf("排空期间静态资源应 200，实际 %d", wStatic.Code)
	}
	if ct := wStatic.Header().Get("Content-Type"); !strings.Contains(ct, "text/css") {
		t.Errorf("静态 CSS Content-Type 应包含 text/css，实际 %q", ct)
	}
}

// TestDrainCoordinatorLifecycle 验证排空协调器的登记/拒绝/到期取消语义。
func TestDrainCoordinatorLifecycle(t *testing.T) {
	d := newDrainCoordinator(60 * time.Millisecond)
	t.Cleanup(d.Stop)

	done, ok := d.Admit()
	if !ok {
		t.Fatal("Begin 前 Admit 应成功")
	}
	d.Begin()
	if !d.IsDraining() {
		t.Fatal("Begin 后 IsDraining 应为 true")
	}
	if _, ok := d.Admit(); ok {
		t.Fatal("Begin 后新的 Admit 应被拒绝")
	}

	waitCh := d.WaitChan()
	done()
	select {
	case <-waitCh:
	case <-time.After(2 * time.Second):
		t.Fatal("所有 done 后 WaitChan 应关闭")
	}

	select {
	case <-d.Context().Done():
	case <-time.After(2 * time.Second):
		t.Fatal("排空窗口到期后根上下文应被取消")
	}
	if !d.DeadlineExceeded() {
		t.Fatal("应标记为排空超时（原因 ErrDrainDeadline）")
	}
	if !errors.Is(context.Cause(d.Context()), ErrDrainDeadline) {
		t.Fatalf("取消原因应为 ErrDrainDeadline，实际 %v", context.Cause(d.Context()))
	}
}

func TestDrainWindowClampedToFiveSeconds(t *testing.T) {
	d := newDrainCoordinator(30 * time.Second)
	if d.Window() != defaultDrainWindow {
		t.Fatalf("排空窗口应钳制到 %s，实际 %s", defaultDrainWindow, d.Window())
	}
	d.Stop()

	d2 := newDrainCoordinator(0)
	if d2.Window() != defaultDrainWindow {
		t.Fatalf("零值应使用默认窗口 %s，实际 %s", defaultDrainWindow, d2.Window())
	}
	d2.Stop()
}

func TestDrainWindowFromEnv(t *testing.T) {
	t.Setenv("SHUTDOWN_DRAIN_TIMEOUT", "250ms")
	if got := drainWindowFromEnv(); got != 250*time.Millisecond {
		t.Errorf("duration 格式解析错误: %s", got)
	}
	t.Setenv("SHUTDOWN_DRAIN_TIMEOUT", "3")
	if got := drainWindowFromEnv(); got != 3*time.Second {
		t.Errorf("整数秒格式解析错误: %s", got)
	}
	t.Setenv("SHUTDOWN_DRAIN_TIMEOUT", "not-a-duration")
	if got := drainWindowFromEnv(); got != defaultDrainWindow {
		t.Errorf("非法值应回退默认 %s，实际 %s", defaultDrainWindow, got)
	}
	os.Unsetenv("SHUTDOWN_DRAIN_TIMEOUT")
	if got := drainWindowFromEnv(); got != defaultDrainWindow {
		t.Errorf("未设置应使用默认 %s，实际 %s", defaultDrainWindow, got)
	}
}

// parseHTTPResult 携带真实 HTTP 调用的结果。
type parseHTTPResult struct {
	code int
	body string
	err  error
}

func waitForHealthReady(t *testing.T, base string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	client := &http.Client{Timeout: 200 * time.Millisecond}
	for time.Now().Before(deadline) {
		resp, err := client.Get(base + "/api/v1/health")
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("服务在 5s 内未就绪: %s", base)
}

// TestShutdownServeCancelsInFlightAndReturnsFailure 验证 A2/A3 端到端：
// 停机信号后，在途解析请求在排空窗口到期时被取消上游并收到明确 503；
// 排空期间健康检查可用；serve 在窗口+1s 预算内退出。
func TestShutdownServeCancelsInFlightAndReturnsFailure(t *testing.T) {
	gin.SetMode(gin.TestMode)

	entered := make(chan struct{}, 1)
	oldShare := parseVideoShareURL
	parseVideoShareURL = func(ctx context.Context, _ string) (*parser.VideoParseInfo, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-ctx.Done() // 模拟长时间挂起的上游，直到生命周期被取消
		return nil, ctx.Err()
	}
	t.Cleanup(func() { parseVideoShareURL = oldShare })

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	sig := make(chan os.Signal, 1)
	cfg := serveConfig{
		Listener:              ln,
		Addr:                  ln.Addr().String(),
		RateLimitRPM:          100000,
		MaxConcurrencyPerIP:   8,
		DrainWindow:           250 * time.Millisecond,
		ShutdownSignal:        sig,
		ConcurrencyRetryAfter: time.Second,
	}

	serveDone := make(chan error, 1)
	go func() { serveDone <- serve(cfg) }()

	base := "http://" + ln.Addr().String()
	waitForHealthReady(t, base)

	client := &http.Client{Timeout: 10 * time.Second}
	reqCtx, cancelReq := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelReq()
	parseURL := base + "/api/v1/parse?url=" + url.QueryEscape("https://v.douyin.com/shutdown/")
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, parseURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	parseRes := make(chan parseHTTPResult, 1)
	go func() {
		resp, err := client.Do(req)
		if err != nil {
			parseRes <- parseHTTPResult{err: err}
			return
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		parseRes <- parseHTTPResult{code: resp.StatusCode, body: string(body)}
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("解析请求未到达 parser（模拟上游）")
	}

	// 排空期间轮询健康检查，应至少观测到一次 200 + draining=true。
	healthObserved := make(chan bool, 1)
	go func() {
		deadline := time.Now().Add(600 * time.Millisecond)
		hc := &http.Client{Timeout: 150 * time.Millisecond}
		for time.Now().Before(deadline) {
			resp, err := hc.Get(base + "/api/v1/health")
			if err == nil {
				body, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK && strings.Contains(string(body), `"draining":true`) {
					healthObserved <- true
					return
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
		healthObserved <- false
	}()

	signalAt := time.Now()
	sig <- os.Interrupt

	select {
	case pr := <-parseRes:
		if pr.err != nil {
			t.Fatalf("解析客户端请求异常: %v", pr.err)
		}
		if pr.code != http.StatusServiceUnavailable || !strings.Contains(pr.body, ErrServiceShuttingDown) {
			t.Fatalf("排空超时后在途请求应收到 503 %s，实际 %d body=%s",
				ErrServiceShuttingDown, pr.code, pr.body)
		}
		t.Logf("在途解析请求在信号后 %s 收到明确失败响应", time.Since(signalAt).Round(time.Millisecond))
	case <-time.After(5 * time.Second):
		t.Fatal("在途解析请求未在排空后返回失败响应")
	}

	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("serve 停机返回错误: %v", err)
		}
		exitedAfter := time.Since(signalAt)
		t.Logf("进程服务在信号后 %s 退出（排空窗口 250ms）", exitedAfter.Round(time.Millisecond))
		if exitedAfter > cfg.DrainWindow+1500*time.Millisecond {
			t.Errorf("停机总耗时 %s 超出 窗口+1s 退出预算", exitedAfter)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve 在排空结束后未退出")
	}

	select {
	case ok := <-healthObserved:
		if !ok {
			t.Error("停机排空期间健康检查应保持可用并报告 draining=true")
		}
	case <-time.After(2 * time.Second):
		t.Error("健康检查观测协程未结束")
	}
}

// TestShutdownDrainEarlyCompletionReturnsSuccess 验证窗口内完成的请求正常
// 返回成功，且服务不必等满整个排空窗口即可退出。
func TestShutdownDrainEarlyCompletionReturnsSuccess(t *testing.T) {
	gin.SetMode(gin.TestMode)

	entered := make(chan struct{}, 1)
	var enterOnce sync.Once
	oldShare := parseVideoShareURL
	parseVideoShareURL = func(ctx context.Context, _ string) (*parser.VideoParseInfo, error) {
		enterOnce.Do(func() { close(entered) })
		timer := time.NewTimer(60 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
			return &parser.VideoParseInfo{Title: "窗口内完成", VideoUrl: "https://example.com/v.mp4"}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	t.Cleanup(func() { parseVideoShareURL = oldShare })

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	sig := make(chan os.Signal, 1)
	cfg := serveConfig{
		Listener:            ln,
		Addr:                ln.Addr().String(),
		RateLimitRPM:        100000,
		MaxConcurrencyPerIP: 8,
		DrainWindow:         2 * time.Second, // 窗口很长，但请求 60ms 完成
		ShutdownSignal:      sig,
	}

	serveDone := make(chan error, 1)
	go func() { serveDone <- serve(cfg) }()
	base := "http://" + ln.Addr().String()
	waitForHealthReady(t, base)

	client := &http.Client{Timeout: 10 * time.Second}
	parseURL := base + "/api/v1/parse?url=" + url.QueryEscape("https://v.douyin.com/early/")
	parseRes := make(chan parseHTTPResult, 1)
	go func() {
		resp, err := client.Get(parseURL)
		if err != nil {
			parseRes <- parseHTTPResult{err: err}
			return
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		parseRes <- parseHTTPResult{code: resp.StatusCode, body: string(body)}
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("解析请求未进入 parser")
	}

	signalAt := time.Now()
	sig <- os.Interrupt

	select {
	case pr := <-parseRes:
		if pr.err != nil {
			t.Fatalf("解析请求异常: %v", pr.err)
		}
		if pr.code != http.StatusOK || !strings.Contains(pr.body, `"status":"success"`) {
			t.Fatalf("窗口内完成的请求应正常返回 200 success，实际 %d body=%s", pr.code, pr.body)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("窗口内完成的请求未返回")
	}

	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("serve 停机返回错误: %v", err)
		}
		exitedAfter := time.Since(signalAt)
		t.Logf("提前排空完成，服务在信号后 %s 退出（未等满 2s 窗口）", exitedAfter.Round(time.Millisecond))
		if exitedAfter > 1500*time.Millisecond {
			t.Errorf("所有请求提前完成时应快速退出，实际耗时 %s", exitedAfter)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve 未在提前排空后退出")
	}
}
