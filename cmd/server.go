package cmd

import (
	"context"
	"errors"
	"fmt"
	"html/template"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/wujunwei928/parse-video/parser"
)

// serveConfig 是 HTTP 服务的运行配置，便于以不同参数装配和在测试中注入
// 停机触发信号与监听器。
type serveConfig struct {
	Addr string
	// Listener 可选；非 nil 时直接在该监听器上 Serve（测试用）。
	Listener net.Listener

	RateLimitRPM int
	// RateLimitBurst 是 RPM 令牌桶突发容量；<=0 时使用基线默认 1
	// （即严格按匀速放行）。高并发压测/部署可通过 RATE_LIMIT_BURST
	// 调大，让按 IP 的在途并发准入（concurrencyGate）成为并发主控。
	RateLimitBurst        int
	MaxConcurrencyPerIP   int
	ConcurrencyRetryAfter time.Duration
	DrainWindow           time.Duration
	CORSOrigins           string
	Username              string
	Password              string

	// ShutdownSignal 可选；非 nil 时用它作为停机触发（测试注入），
	// 为 nil 时注册 os.Interrupt 与 syscall.SIGTERM（容器 docker stop
	// 发送 SIGTERM，Windows 控制台 Ctrl+C 对应 os.Interrupt）。
	ShutdownSignal chan os.Signal
}

// serveComponents 持有需要在服务生命周期结束时清理的组件。
type serveComponents struct {
	limiter *ipRateLimiter
	gate    *concurrencyGate
	drain   *drainCoordinator
}

// newServeEngine 装配完整的 Gin 引擎与准入/排空组件。
// 中间件栈：Recovery → CORS → 日志 → RPM 限流 → Basic Auth
// → 解析路由专属[停机守卫 + IP 并发准入 + 生命周期绑定] → handler。
func newServeEngine(cfg serveConfig) (*gin.Engine, *serveComponents) {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(recoveryMiddleware())
	r.Use(corsMiddleware(cfg.CORSOrigins))
	r.Use(requestLogMiddleware())

	rpm := cfg.RateLimitRPM
	if rpm <= 0 {
		rpm = getEnvInt("RATE_LIMIT_RPM", 60)
	}
	burst := cfg.RateLimitBurst
	if burst <= 0 {
		burst = 1 // 保持基线行为：RPM 令牌桶 burst=1
	}
	limiter := newIPRateLimiterWithBurst(rpm, burst)

	// RPM 速率限制只保护解析 API 之外的通用频率；健康检查与平台列表是
	// 廉价只读端点，静态资源是纯文件服务，均不受其约束。
	r.Use(rateLimitMiddleware(limiter, "/api/v1/health", "/static/", "/api/v1/platforms"))

	exemptPaths := map[string]bool{
		"/api/v1/health":    true,
		"/api/v1/platforms": true,
		"/":                 true,
	}
	r.Use(basicAuthMiddleware(cfg.Username, cfg.Password, exemptPaths))

	gate := newConcurrencyGate(cfg.MaxConcurrencyPerIP, cfg.ConcurrencyRetryAfter)
	drain := newDrainCoordinator(cfg.DrainWindow)
	admission := parseAdmissionMiddleware(drain, gate)

	// 静态资源（CSS/JS/favicon）：不挂载并发准入中间件。
	registerStaticRoutes(r)

	// Web UI
	if templateFS != nil {
		tmpl, err := parseTemplates()
		if err != nil {
			// 模板缺失属于部署缺陷；与旧行为一致地返回错误由调用方处理，
			// 这里通过 panic 不合适，改为记录并跳过 UI（API 仍可用）。
			log.Printf("模板加载失败: %v", err)
		} else {
			r.SetHTMLTemplate(tmpl)
			r.GET("/", func(c *gin.Context) {
				c.HTML(http.StatusOK, "index.html", gin.H{
					"title": "github.com/wujunwei928/parse-video Demo",
				})
			})
		}
	}

	// v1 API：健康检查与平台列表不经过准入/排空中间件。
	v1 := r.Group("/api/v1")
	{
		v1.GET("/health", healthHandlerWithStats(gate, drain))
		v1.GET("/platforms", platformsHandler)

		parseV1 := v1.Group("/parse", admission)
		parseV1.GET("", v1ParseURLHandler)
		parseV1.GET("/:source/:video_id", v1ParseIDHandler)
	}

	// 旧路由（向后兼容）：同样受并发准入与生命周期收敛保护。
	r.GET("/video/share/url/parse", admission, legacyParseURLHandler)
	r.GET("/video/id/parse", admission, legacyParseIDHandler)

	return r, &serveComponents{limiter: limiter, gate: gate, drain: drain}
}

// parseTemplates 加载内嵌模板；抽成函数便于测试与错误处理。
func parseTemplates() (*template.Template, error) {
	return template.ParseFS(templateFS, "*.html")
}

// healthHandlerWithStats 在基础健康信息之外暴露并发准入与排空状态，
// 让“并发准入”可观测；排空期间 status 仍为 ok（进程存活且健康端点可用）。
func healthHandlerWithStats(gate *concurrencyGate, drain *drainCoordinator) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"status":    "ok",
			"version":   Version,
			"platforms": len(parser.VideoSourceInfoMapping),
			"concurrency": gin.H{
				"max_per_ip":     gate.MaxPerIP(),
				"active_total":   gate.ActiveTotal(),
				"tracked_ips":    gate.TrackedIPs(),
				"admitted_total": gate.AdmittedTotal(),
				"rejected_total": gate.RejectedTotal(),
			},
			"draining": drain.IsDraining(),
		})
	}
}

// serve 装配并运行 HTTP 服务，直到启动失败或收到停机信号后完成排空退出。
func serve(cfg serveConfig) error {
	r, comps := newServeEngine(cfg)
	defer comps.limiter.Stop()
	defer comps.drain.Stop()

	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           r,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      40 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	log.Printf("服务启动，监听端口 %s（单 IP 并发上限 %d，排空窗口 %s）",
		cfg.Addr, comps.gate.MaxPerIP(), comps.drain.Window())

	serveErr := make(chan error, 1)
	go func() {
		var err error
		if cfg.Listener != nil {
			err = srv.Serve(cfg.Listener)
		} else {
			err = srv.ListenAndServe()
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- fmt.Errorf("服务监听失败 %s: %w", cfg.Addr, err)
			return
		}
		serveErr <- nil
	}()

	sigCh := cfg.ShutdownSignal
	if sigCh == nil {
		sigCh = make(chan os.Signal, 1)
		signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	}

	select {
	case err := <-serveErr:
		return err
	case sig := <-sigCh:
		log.Printf("收到停机信号 %v，开始优雅排空", sig)
	}

	return shutdownServer(srv, comps.drain)
}

// shutdownServer 执行停机排空收敛：
//  1. Begin 后解析路由立即拒绝新请求（健康/平台/静态不受影响，服务仍在监听）；
//  2. 等待在途解析请求在窗口内自然完成（提前完成则立即进入关闭）；
//  3. 窗口到期则取消全部在途生命周期，handler 写出明确的 503 失败响应；
//  4. srv.Shutdown 在 800ms 预算内等待连接收尾，超时则强制 Close，
//     保证排空结束后进程在 1 秒内退出。
func shutdownServer(srv *http.Server, drain *drainCoordinator) error {
	drain.Begin()
	log.Printf("已停止接受新的解析请求，等待在途解析请求完成（排空窗口上限 %s）", drain.Window())

	select {
	case <-drain.WaitChan():
		log.Println("排空完成：所有在途解析请求均在窗口内正常结束")
	case <-time.After(drain.Window() + 100*time.Millisecond):
		// 窗口定时器通常已在 window 时刻取消；这里兜底显式取消，
		// 确保仍未结束的请求立即取消上游并返回失败。
		drain.CancelDeadline()
		log.Printf("排空窗口 %s 结束，仍有在途解析请求，已取消上游请求并返回明确失败响应", drain.Window())
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), postDrainShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP 服务器收尾超时或失败: %v，强制关闭连接以保证进程按时退出", err)
		_ = srv.Close()
	}
	log.Println("Server exiting")
	return nil
}

// drainWindowFromEnv 读取 SHUTDOWN_DRAIN_TIMEOUT：支持 Go duration
// （如 "500ms"、"2s"）或纯整数秒（如 "5"）；非法或未设置时使用默认 5s，
// 最终由 drainCoordinator 钳制到不超过 5s。
func drainWindowFromEnv() time.Duration {
	v := strings.TrimSpace(os.Getenv("SHUTDOWN_DRAIN_TIMEOUT"))
	if v == "" {
		return defaultDrainWindow
	}
	if d, err := time.ParseDuration(v); err == nil && d > 0 {
		return d
	}
	if n, err := strconv.Atoi(v); err == nil && n > 0 {
		return time.Duration(n) * time.Second
	}
	return defaultDrainWindow
}
