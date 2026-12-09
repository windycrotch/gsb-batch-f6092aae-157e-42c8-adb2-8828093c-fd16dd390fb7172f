package cmd

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
)

// 停机与并发准入相关的错误码。
const (
	// ErrServiceShuttingDown 在服务排空期间拒绝新解析请求、或排空超时取消
	// 在途请求时返回，客户端应在服务重启后重试。
	ErrServiceShuttingDown = "SERVICE_SHUTTING_DOWN"
)

const (
	// defaultMaxParseConcurrencyPerIP 是未显式配置时单个来源 IP 允许的
	// 最大在途解析请求数。取压测预算规模 200：既给单 IP 突发设置硬上限，
	// 又保证题述 200 并发 / 50ms 场景可以整体准入。
	defaultMaxParseConcurrencyPerIP = 200
	// defaultConcurrencyRetryAfter 是并发准入拒绝时建议客户端等待的秒数。
	defaultConcurrencyRetryAfter = time.Second
	// defaultDrainWindow 是收到停机信号后给在途解析请求的默认排空窗口，
	// 同时也是允许的最大窗口（题面要求不超过 5 秒）。
	defaultDrainWindow = 5 * time.Second
	maxDrainWindow     = 5 * time.Second
	// postDrainShutdownTimeout 是排空结束后 http.Server.Shutdown 的最长等待，
	// 保证“排空结束后 1 秒内退出”的预算。
	postDrainShutdownTimeout = 800 * time.Millisecond
)

// ErrDrainDeadline 是排空窗口到期时取消在途解析生命周期的原因。
var ErrDrainDeadline = errors.New("parse drain window elapsed")

// lifecycleContextKey 用于在 gin.Context 中存放本次解析请求的生命周期观测句柄。
type lifecycleContextKeyType struct{}

var lifecycleContextKey = lifecycleContextKeyType{}

// parseLifecycle 标记一个解析请求绑定的可取消生命周期来源。
type parseLifecycle struct {
	drain *drainCoordinator
}

// drainDeadlineReached 报告排空窗口是否已到期（在途请求因此被取消）。
func (l *parseLifecycle) drainDeadlineReached() bool {
	return l != nil && l.drain != nil && l.drain.DeadlineExceeded()
}

// clientSourceIP 从 RemoteAddr 中提取来源 IP。
// 只信任 TCP 对端地址，不读取 X-Forwarded-For，避免伪造头绕过按 IP 隔离
// （与既有 RateLimitRemoteAddrOnly 测试约定一致）。
func clientSourceIP(c *gin.Context) string {
	ip, _, err := net.SplitHostPort(c.Request.RemoteAddr)
	if err != nil {
		return c.Request.RemoteAddr
	}
	return ip
}

// concurrencyGate 是按来源 IP 隔离的非阻塞并发准入控制器。
//
// 与基于令牌桶的 RPM 限流不同，这里约束的是“同时在途”的解析请求数：
// TryAcquire 永不排队，额度不足时立即返回 false，由中间件给出 429 与
// Retry-After。每个 IP 的计数在请求释放后立即删除键，因此历史 IP 不会
// 在 map 中累积。
type concurrencyGate struct {
	maxPerIP   int
	retryAfter time.Duration

	mu     sync.Mutex
	active map[string]int

	activeTotal atomic.Int64 // 当前所有 IP 的在途准入数（观测用）
	admitted    atomic.Int64 // 进程生命周期内累计准入数（观测用）
	rejected    atomic.Int64 // 进程生命周期内累计被并发准入拒绝数（观测用）
}

func newConcurrencyGate(maxPerIP int, retryAfter time.Duration) *concurrencyGate {
	if maxPerIP <= 0 {
		maxPerIP = defaultMaxParseConcurrencyPerIP
	}
	if retryAfter <= 0 {
		retryAfter = defaultConcurrencyRetryAfter
	}
	return &concurrencyGate{
		maxPerIP:   maxPerIP,
		retryAfter: retryAfter,
		active:     make(map[string]int),
	}
}

// TryAcquire 为 ip 预留一个并发槽位。成功时返回非空 release（必须调用一次）
// 与 true；该 IP 已有 maxPerIP 个在途请求时返回 nil, false，不阻塞调用方。
func (g *concurrencyGate) TryAcquire(ip string) (func(), bool) {
	g.mu.Lock()
	if g.active[ip] >= g.maxPerIP {
		g.mu.Unlock()
		g.rejected.Add(1)
		return nil, false
	}
	g.active[ip]++
	g.mu.Unlock()

	g.activeTotal.Add(1)
	g.admitted.Add(1)

	var once sync.Once
	release := func() {
		once.Do(func() {
			g.mu.Lock()
			if n := g.active[ip] - 1; n <= 0 {
				// 计数归零即删除键：同一 IP 的计数可回收，
				// 长时间运行不会因历史 IP 累积内存。
				delete(g.active, ip)
			} else {
				g.active[ip] = n
			}
			g.mu.Unlock()
			g.activeTotal.Add(-1)
		})
	}
	return release, true
}

// ActiveFor 返回某 IP 当前在途数（测试与观测用）。
func (g *concurrencyGate) ActiveFor(ip string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.active[ip]
}

// TrackedIPs 返回当前持有计数的 IP 数量（测试与观测用）。
func (g *concurrencyGate) TrackedIPs() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.active)
}

func (g *concurrencyGate) MaxPerIP() int { return g.maxPerIP }

func (g *concurrencyGate) ActiveTotal() int64 { return g.activeTotal.Load() }

func (g *concurrencyGate) AdmittedTotal() int64 { return g.admitted.Load() }

func (g *concurrencyGate) RejectedTotal() int64 { return g.rejected.Load() }

// RetryAfterSeconds 返回并发超限时建议的重试等待秒数（向上取整，至少 1）。
func (g *concurrencyGate) RetryAfterSeconds() int {
	return durationSecondsCeil(g.retryAfter)
}

func durationSecondsCeil(d time.Duration) int {
	s := int((d + time.Second - 1) / time.Second)
	if s < 1 {
		return 1
	}
	return s
}

// drainCoordinator 管理停机排空生命周期：
//   - Admit 在停机开始前登记在途解析请求（WaitGroup），停机开始后拒绝新请求；
//   - Begin 进入排空状态并启动窗口定时器，窗口到期时以 ErrDrainDeadline
//     取消根上下文，进而取消所有在途解析请求绑定的生命周期与上游调用；
//   - WaitChan 在所有已登记请求结束后关闭，用于“窗口内完成则提前进入退出”。
type drainCoordinator struct {
	window time.Duration

	mu       sync.Mutex
	draining bool
	wg       sync.WaitGroup
	waitCh   chan struct{}

	ctx    context.Context
	cancel context.CancelCauseFunc

	stopCh   chan struct{}
	stopOnce sync.Once
}

func newDrainCoordinator(window time.Duration) *drainCoordinator {
	if window <= 0 {
		window = defaultDrainWindow
	}
	if window > maxDrainWindow {
		window = maxDrainWindow
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	return &drainCoordinator{
		window: window,
		ctx:    ctx,
		cancel: cancel,
		stopCh: make(chan struct{}),
	}
}

func (d *drainCoordinator) Window() time.Duration { return d.window }

// IsDraining 报告是否已收到停机信号并进入排空状态。
func (d *drainCoordinator) IsDraining() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.draining
}

func (d *drainCoordinator) Context() context.Context { return d.ctx }

// RetryAfterSeconds 是停机拒绝响应建议的重试等待（排空窗口秒数，至少 1）。
func (d *drainCoordinator) RetryAfterSeconds() int {
	return durationSecondsCeil(d.window)
}

// Admit 登记一个解析请求。返回的 done 必须在请求结束时调用。
// 停机开始后调用返回 ok=false，调用方应直接给出 503。
//
// 持锁期间完成 draining 检查与 wg.Add，与 Begin 互斥，保证 Begin 之后
// 不会再有新的 WaitGroup 增量漏掉等待。
func (d *drainCoordinator) Admit() (done func(), ok bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.draining {
		return nil, false
	}
	d.wg.Add(1)
	var once sync.Once
	return func() { once.Do(d.wg.Done) }, true
}

// Begin 标记服务进入停机排空，并武装窗口到期取消定时器。
// 重复调用安全。
func (d *drainCoordinator) Begin() {
	d.mu.Lock()
	already := d.draining
	d.draining = true
	d.mu.Unlock()
	if already {
		return
	}
	go func() {
		timer := time.NewTimer(d.window)
		defer timer.Stop()
		select {
		case <-timer.C:
			d.cancel(ErrDrainDeadline)
		case <-d.stopCh:
			// 排空提前完成、进程即将退出，无需再等到窗口到期。
		}
	}()
}

// WaitChan 返回在所有已登记解析请求结束后关闭的通道。
// 必须在 Begin 之后调用（此时不会再有新的 Admit 增量）。
func (d *drainCoordinator) WaitChan() <-chan struct{} {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.waitCh == nil {
		d.waitCh = make(chan struct{})
		go func() {
			d.wg.Wait()
			close(d.waitCh)
		}()
	}
	return d.waitCh
}

// DeadlineExceeded 报告排空窗口是否已到期取消。
func (d *drainCoordinator) DeadlineExceeded() bool {
	return errors.Is(context.Cause(d.ctx), ErrDrainDeadline)
}

// CancelDeadline 立即按排空超时取消所有在途生命周期（窗口兜底路径）。
func (d *drainCoordinator) CancelDeadline() {
	d.cancel(ErrDrainDeadline)
}

// Stop 终止窗口定时器 goroutine（进程退出前调用）。
func (d *drainCoordinator) Stop() {
	d.stopOnce.Do(func() { close(d.stopCh) })
}

// parseAdmissionMiddleware 是解析路由专属的准入与生命周期中间件：
//  1. 停机排空守卫：排空期间新解析请求立即 503，不进入解析；
//  2. 按来源 IP 的非阻塞并发准入：超额立即 429 + Retry-After，不排队；
//  3. 为每个准入请求绑定同一个可取消生命周期：客户端断开（请求上下文
//     取消）或排空窗口到期（drain 根上下文取消）都会取消该生命周期，
//     进而取消上游 HTTP 请求并释放连接。
//
// 健康检查、平台列表与静态资源不挂载本中间件，因此排空期间始终可用，
// 也不受并发准入限制。
func parseAdmissionMiddleware(drain *drainCoordinator, gate *concurrencyGate) gin.HandlerFunc {
	return func(c *gin.Context) {
		// 1) 停机排空守卫 + 在途 cohort 登记
		doneDrain, accepted := drain.Admit()
		if !accepted {
			c.Header("Retry-After", strconv.Itoa(drain.RetryAfterSeconds()))
			sendError(c, http.StatusServiceUnavailable, ErrServiceShuttingDown,
				"服务正在停机排空，暂不接受新的解析请求，请稍后重试")
			c.Abort()
			return
		}
		defer doneDrain()

		// 2) 按 IP 并发准入（立即拒绝，不排队）
		ip := clientSourceIP(c)
		release, acquired := gate.TryAcquire(ip)
		if !acquired {
			c.Header("Retry-After", strconv.Itoa(gate.RetryAfterSeconds()))
			sendError(c, http.StatusTooManyRequests, ErrRateLimited,
				"同一来源 IP 的并发解析请求数已达上限 "+
					strconv.Itoa(gate.MaxPerIP())+
					"，请在 "+strconv.Itoa(gate.RetryAfterSeconds())+" 秒后重试")
			c.Abort()
			return
		}
		defer release()

		// 3) 绑定可取消生命周期：父上下文为请求上下文（客户端断开即取消），
		//    并链接排空根上下文（停机窗口到期即取消）。
		lifeCtx, cancelLife := context.WithCancelCause(c.Request.Context())
		defer cancelLife(nil)
		stopLink := context.AfterFunc(drain.Context(), func() {
			cancelLife(ErrDrainDeadline)
		})
		defer stopLink()

		c.Request = c.Request.WithContext(lifeCtx)
		c.Set(lifecycleContextKey, &parseLifecycle{drain: drain})

		c.Next()
	}
}

// sendParseError 统一写出解析失败响应，并把停机排空导致的取消映射为
// 明确的 503 SERVICE_SHUTTING_DOWN；其余错误沿用既有分类。
// 关键不变量：只有 err == nil 时 handler 才会写成功响应，因此上游被
// 取消后绝不会再向客户端写入成功结果。
func sendParseError(c *gin.Context, err error) {
	status, code := classifyParseError(err)
	message := parseErrorMessage(err)

	if v, ok := c.Get(lifecycleContextKey); ok {
		if life, ok := v.(*parseLifecycle); ok && life.drainDeadlineReached() {
			status = http.StatusServiceUnavailable
			code = ErrServiceShuttingDown
			message = "服务正在停机排空，解析请求未在排空窗口内完成，已取消上游请求，请稍后重试"
		}
	}
	sendError(c, status, code, message)
}
