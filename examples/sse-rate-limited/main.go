// Command sse-rate-limited demonstrates an SSE service whose per-client-IP
// concurrency quota is tied to the stream lifecycle:
//
//   - streams from the same egress IP share one quota
//   - a rejected (429) request creates no stream and occupies no quota
//   - every stream releases its slot exactly once, on client disconnect,
//     server-side close (SSEContext.Close / CloseAllSSE), or Shutdown
//
// Run:
//
//	go run .                 # serves on :8080
//	PORT=9090 QUOTA=4 go run .
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/DevanshuTripathi/vodka"
)

func main() {
	app := vodka.DefaultRouter()
	app.Use(vodka.AllowCORS([]string{"*"}))

	// Behind a reverse proxy, call app.SetTrustedProxies(...) so the real
	// client IP is read from X-Forwarded-For. Localhost traffic is trusted
	// here so the bundled load generator can simulate multiple egress IPs.
	if err := app.SetTrustedProxies([]string{"127.0.0.1/8", "::1/128"}); err != nil {
		log.Fatalf("trusted proxies: %v", err)
	}

	quota := envInt("QUOTA", 5)
	limiter := vodka.NewSSELimiter(quota)

	// Long-lived event stream. All tabs behind one egress IP draw from the
	// same quota; the 6th concurrent tab gets a fast 429.
	app.SSELimited("/events", limiter, func(c *vodka.SSEContext) {
		log.Printf("stream opened ip=%s active=%d", c.IP(), limiter.TotalActive())
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-c.Done():
				log.Printf("stream closed ip=%s active=%d", c.IP(), limiter.TotalActive())
				return
			case now := <-ticker.C:
				if err := c.Send("tick", vodka.M{"time": now.Unix()}); err != nil {
					return
				}
			}
		}
	})

	// Observability: current occupancy + cumulative allow/reject counters.
	app.GET("/stats", func(c *vodka.Context) {
		stats := limiter.Stats()
		c.JSON(200, vodka.M{
			"active_streams": stats.TotalActive,
			"engine_tracks":  app.ActiveSSE(),
			"allowed_total":  stats.Allowed,
			"rejected_total": stats.Rejected,
			"quota_per_ip":   quota,
		})
	})

	// Operator action: terminate every stream server-side. Slots are
	// released immediately and new connections are accepted again.
	app.POST("/admin/close-all", func(c *vodka.Context) {
		n := app.CloseAllSSE()
		c.JSON(200, vodka.M{"closed": n})
	})

	addr := ":" + strconv.Itoa(envInt("PORT", 8080))

	// Graceful shutdown: all SSE streams end and release within 3 seconds.
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
		<-sigCh
		log.Println("shutting down: closing all SSE streams ...")
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := app.Shutdown(ctx); err != nil {
			log.Printf("shutdown error: %v", err)
		}
	}()

	if err := app.Run(addr); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("server failed: %v", err)
	}
	log.Println("server stopped; all limiter counters are in-memory, restart starts clean")
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}
