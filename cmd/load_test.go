package cmd

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/wujunwei928/parse-video/parser"
)

// percentileDuration 用 nearest-rank 计算百分位耗时；p 取 0..100 整数。
func percentileDuration(durations []time.Duration, p int) time.Duration {
	if len(durations) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	rank := (p*len(sorted) + 99) / 100 // ceil(p% * n)
	idx := rank - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func maxDuration(durations []time.Duration) time.Duration {
	var max time.Duration
	for _, d := range durations {
		if d > max {
			max = d
		}
	}
	return max
}

// stubParseWithDelay 用可控延迟的 stub 替换解析入口，模拟上游 50ms 延迟，
// 且响应上下文取消（停机/断开）时立即返回。
func stubParseWithDelay(tb testing.TB, delay time.Duration) {
	tb.Helper()
	old := parseVideoShareURL
	parseVideoShareURL = func(ctx context.Context, _ string) (*parser.VideoParseInfo, error) {
		if delay > 0 {
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return &parser.VideoParseInfo{Title: "wave", VideoUrl: "https://example.com/wave.mp4"}, nil
	}
	tb.Cleanup(func() { parseVideoShareURL = old })
}

// newWaveRouter 装配只包含准入中间件与 v1 解析 handler 的路由器，
// 隔离 RPM/认证/日志等无关中间件，聚焦并发准入与生命周期开销。
func newWaveRouter(tb testing.TB, maxPerIP int) (*gin.Engine, *concurrencyGate, *drainCoordinator) {
	tb.Helper()
	gin.SetMode(gin.TestMode)
	gate := newConcurrencyGate(maxPerIP, time.Second)
	drain := newDrainCoordinator(time.Hour)
	tb.Cleanup(drain.Stop)
	r := gin.New()
	r.Use(parseAdmissionMiddleware(drain, gate))
	r.GET("/api/v1/parse", v1ParseURLHandler)
	return r, gate, drain
}

// newWaveRequest 构造带固定来源 IP（端口按序号变化，主机相同）的请求。
func newWaveRequest(ip string, index int) *http.Request {
	req := httptest.NewRequest("GET", "/api/v1/parse?url=https://v.douyin.com/wave/", nil)
	req.RemoteAddr = ip + ":" + strconv.Itoa(40000+index)
	return req
}

// runWaveInProcess 并发发起 n 个同源 IP 的解析请求（进程内 ServeHTTP，
// 排除 TCP/客户端开销，度量服务端准入+处理耗时）。
func runWaveInProcess(n int, ip string, r *gin.Engine) []waveResult {
	results := make([]waveResult, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			w := httptest.NewRecorder()
			req := newWaveRequest(ip, i)
			start := time.Now()
			r.ServeHTTP(w, req)
			results[i] = waveResult{
				code: w.Code,
				body: w.Body.String(),
				dur:  time.Since(start),
			}
		}(i)
	}
	wg.Wait()
	return results
}

// TestPerformanceBudget200Wave 对应 A5/A6 的功能侧验证：
// 200 个并发解析请求、上游模拟 50ms，单 IP 上限 >= 200 时全部准入，
// 被准入请求 P95 <= 300ms、P99 <= 800ms；结束后计数完全回收。
func TestPerformanceBudget200Wave(t *testing.T) {
	stubParseWithDelay(t, 50*time.Millisecond)
	r, gate, _ := newWaveRouter(t, 200)

	results := runWaveInProcess(200, "10.20.30.40", r)

	var admitted []time.Duration
	statusCounts := map[int]int{}
	for _, res := range results {
		statusCounts[res.code]++
		if res.code == 200 {
			admitted = append(admitted, res.dur)
		}
	}
	p50 := percentileDuration(admitted, 50)
	p95 := percentileDuration(admitted, 95)
	p99 := percentileDuration(admitted, 99)
	max := maxDuration(admitted)
	t.Logf("200 波次: status=%v 准入=%d P50=%s P95=%s P99=%s max=%s",
		statusCounts, len(admitted), p50.Round(time.Microsecond),
		p95.Round(time.Microsecond), p99.Round(time.Microsecond), max.Round(time.Microsecond))

	if statusCounts[200] != 200 {
		t.Fatalf("上限 200 时 200 个请求应全部准入并成功，状态分布=%v", statusCounts)
	}
	if p95 > 300*time.Millisecond {
		t.Errorf("被准入请求 P95=%s 超过预算 300ms", p95)
	}
	if p99 > 800*time.Millisecond {
		t.Errorf("被准入请求 P99=%s 超过预算 800ms", p99)
	}
	if gate.ActiveTotal() != 0 || gate.TrackedIPs() != 0 {
		t.Errorf("压测结束后并发计数应回收: active=%d trackedIPs=%d",
			gate.ActiveTotal(), gate.TrackedIPs())
	}
}

// TestPerformanceBudgetRejectedFast 验证被并发准入拒绝的请求在 20ms 内返回，
// 且超出额度的请求被立即拒绝、不排队。
func TestPerformanceBudgetRejectedFast(t *testing.T) {
	stubParseWithDelay(t, 50*time.Millisecond)
	r, _, _ := newWaveRouter(t, 16)

	results := runWaveInProcess(200, "10.20.30.41", r)

	var rejected []time.Duration
	admitted, rejectedCount, unexpected := 0, 0, 0
	for _, res := range results {
		switch res.code {
		case 200:
			admitted++
		case 429:
			rejectedCount++
			rejected = append(rejected, res.dur)
			if !containsJSONField(res.body, "code", ErrRateLimited) {
				t.Errorf("限流响应缺少 %s: %s", ErrRateLimited, res.body)
			}
		default:
			unexpected++
			t.Errorf("意外状态码 %d: %s", res.code, res.body)
		}
	}
	t.Logf("限流波次: 准入=%d 拒绝=%d 意外=%d", admitted, rejectedCount, unexpected)
	if admitted != 16 || rejectedCount != 184 {
		t.Fatalf("应恰好 16 个准入、184 个拒绝，实际 %d/%d", admitted, rejectedCount)
	}
	p95 := percentileDuration(rejected, 95)
	p99 := percentileDuration(rejected, 99)
	max := maxDuration(rejected)
	t.Logf("被限流请求耗时(ns): P50=%d P95=%d P99=%d max=%d",
		percentileDuration(rejected, 50).Nanoseconds(),
		p95.Nanoseconds(), p99.Nanoseconds(), max.Nanoseconds())
	if p99 > 20*time.Millisecond {
		t.Errorf("被限流请求 P99=%s 超过 20ms 预算", p99)
	}
}

// TestRateLimitBurstCompositionWithConcurrencyWave 验证完整生产引擎中
// RPM 突发容量（RATE_LIMIT_BURST）与按 IP 并发准入协同：burst 足够大时
// 200 个同源并发请求全部穿过 RPM 层并被并发门控整体准入。
func TestRateLimitBurstCompositionWithConcurrencyWave(t *testing.T) {
	stubParseWithDelay(t, 50*time.Millisecond)

	r, comps := newServeEngine(serveConfig{
		Addr:                  ":0",
		RateLimitRPM:          100000,
		RateLimitBurst:        200,
		MaxConcurrencyPerIP:   200,
		ConcurrencyRetryAfter: time.Second,
		DrainWindow:           time.Hour,
	})
	t.Cleanup(comps.drain.Stop)
	t.Cleanup(comps.limiter.Stop)

	results := runWaveInProcess(200, "10.20.30.50", r)
	status := map[int]int{}
	var admitted []time.Duration
	for _, res := range results {
		status[res.code]++
		if res.code == 200 {
			admitted = append(admitted, res.dur)
		}
	}
	t.Logf("完整引擎 200 波次状态分布=%v P95=%s", status, percentileDuration(admitted, 95).Round(time.Millisecond))
	if status[200] != 200 {
		t.Fatalf("burst=200 且并发上限=200 时应全部准入，实际分布=%v", status)
	}
	if p95 := percentileDuration(admitted, 95); p95 > time.Second {
		t.Errorf("完整引擎 P95=%s 异常偏高（宽松上界 1s）", p95)
	}
	if comps.gate.TrackedIPs() != 0 {
		t.Errorf("波次结束后 IP 计数应回收，剩余 %d 个 IP", comps.gate.TrackedIPs())
	}
}

// BenchmarkParseConcurrency 复现题述压测形态：每轮 200 个同源 IP 并发
// 解析请求，上游模拟 50ms 延迟，单 IP 上限 200（全部准入）。
// 运行：go test -bench BenchmarkParseConcurrency -benchmem -count=3 ./cmd/...
func BenchmarkParseConcurrency(b *testing.B) {
	stubParseWithDelay(b, 50*time.Millisecond)
	gin.SetMode(gin.TestMode)

	const waveSize = 200
	gate := newConcurrencyGate(waveSize, time.Second)
	drain := newDrainCoordinator(time.Hour)
	defer drain.Stop()
	r := gin.New()
	r.Use(parseAdmissionMiddleware(drain, gate))
	r.GET("/api/v1/parse", v1ParseURLHandler)

	// 预热一次，避免首轮调度/定时器初始化影响测量。
	runWaveInProcess(waveSize, "10.9.8.7", r)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		durations := make([]time.Duration, waveSize)
		var wg sync.WaitGroup
		waveStart := time.Now()
		var failed atomic.Int32
		for j := 0; j < waveSize; j++ {
			wg.Add(1)
			go func(j int) {
				defer wg.Done()
				w := httptest.NewRecorder()
				req := newWaveRequest("10.9.8.7", j)
				start := time.Now()
				r.ServeHTTP(w, req)
				durations[j] = time.Since(start)
				if w.Code != 200 {
					failed.Add(1)
				}
			}(j)
		}
		wg.Wait()
		waveElapsed := time.Since(waveStart)

		p95 := percentileDuration(durations, 95)
		p99 := percentileDuration(durations, 99)
		b.ReportMetric(float64(p95.Microseconds())/1000.0, "p95_ms")
		b.ReportMetric(float64(p99.Microseconds())/1000.0, "p99_ms")
		b.ReportMetric(float64(waveElapsed.Microseconds())/1000.0, "wave_ms")
		if failed.Load() != 0 {
			b.Fatalf("波次中有 %d 个请求未返回 200", failed.Load())
		}
		if i == 0 {
			b.Logf("wave p50=%s p95=%s p99=%s waveWall=%s",
				percentileDuration(durations, 50).Round(time.Microsecond),
				p95.Round(time.Microsecond), p99.Round(time.Microsecond),
				waveElapsed.Round(time.Microsecond))
		}
	}
}
