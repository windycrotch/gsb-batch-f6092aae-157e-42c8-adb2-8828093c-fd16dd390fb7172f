// Package lanserve hosts a self-contained LAN speed test: an HTTP server with
// an embedded browser page so any device on the network can test its speed
// against this machine.
//
// Every test round runs inside a Session. The browser creates a session
// before measuring and attaches its id to every download, upload and ping
// request; the server keeps per-session byte and timing totals, reaps
// sessions whose clients vanish, and rejects any request whose id is
// missing, unknown or already ended.
package lanserve

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/CognitoBit/netpulse/internal/netutil"
)

// DefaultPort is tried first; if taken (and the user didn't pick a port
// explicitly), the OS assigns a free one.
const DefaultPort = 7333

// Shutdown timing, sized to the required budget: stop accepting new
// sessions immediately on interrupt, end in-flight transfers within 2s,
// then drain the HTTP listener and exit well inside 3s.
const (
	shutdownInFlightBudget = 2 * time.Second
	httpShutdownBudget     = 1 * time.Second
)

// ReqEvent describes one completed client request (or session lifecycle
// transition) for the activity log.
type ReqEvent struct {
	Time      time.Time
	ClientIP  string
	SessionID string // "" only for the session-less index page
	Path      string
	Lifecycle string // "created"/"completed"/"reaped"/"interrupted" for Path=="session"
	Bytes     int64
	Duration  time.Duration
	RateBps   float64 // 0 for non-transfer endpoints
	Failed    bool    // transfer ended early or was interrupted
}

// Server is a running LAN speed test server.
type Server struct {
	URLs   []string        // http://<lan-ip>:<port> for every LAN interface
	Port   int             // actual bound port
	Events <-chan ReqEvent // activity feed: requests and session lifecycle

	http    *http.Server
	manager *Manager
}

// Start binds 0.0.0.0 and begins serving. portExplicit disables the
// random-port fallback so a user-chosen port fails loudly instead.
func Start(ctx context.Context, port int, portExplicit bool) (*Server, error) {
	return startWithConfig(ctx, port, portExplicit, managerConfig{})
}

func startWithConfig(ctx context.Context, port int, portExplicit bool, cfg managerConfig) (*Server, error) {
	ln, err := net.Listen("tcp4", fmt.Sprintf("0.0.0.0:%d", port))
	if err != nil && !portExplicit {
		ln, err = net.Listen("tcp4", "0.0.0.0:0")
	}
	if err != nil {
		return nil, fmt.Errorf("bind port %d: %w", port, err)
	}
	actualPort := ln.Addr().(*net.TCPAddr).Port

	mgr := newManager(cfg)
	srv := &http.Server{Handler: newMux(mgr), ReadHeaderTimeout: 10 * time.Second}

	s := &Server{Port: actualPort, Events: mgr.events, http: srv, manager: mgr}
	for _, ip := range netutil.LanIPs() {
		s.URLs = append(s.URLs, fmt.Sprintf("http://%s:%d", ip, actualPort))
	}
	if len(s.URLs) == 0 {
		s.URLs = append(s.URLs, fmt.Sprintf("http://localhost:%d", actualPort))
	}

	serveErr := make(chan error, 1)
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
		}
	}()

	go func() {
		select {
		case <-ctx.Done():
			s.shutdown()
		case err := <-serveErr:
			// Fatal listener error: still tear down bookkeeping cleanly.
			mgr.beginShutdown()
			mgr.stopReaper()
			mgr.emit(ReqEvent{Time: time.Now(), Path: "!error", ClientIP: err.Error()})
			mgr.closeEvents()
		}
	}()
	return s, nil
}

// shutdown runs the ordered, bounded shutdown:
//  1. mark the server as stopping — session creation and attributed
//     requests fail from this instant on (new sessions stop being accepted);
//  2. cancel every active session and wait for its in-flight transfers to
//     end (marked interrupted), bounded by shutdownInFlightBudget;
//  3. stop the HTTP listener (no port remains bound), bounded by
//     httpShutdownBudget;
//  4. stop the reaper and close the activity channel.
func (s *Server) shutdown() {
	mgr := s.manager
	mgr.beginShutdown()

	inFlightCtx, cancelInFlight := context.WithTimeout(context.Background(), shutdownInFlightBudget)
	mgr.interruptAll(inFlightCtx)
	cancelInFlight()

	httpCtx, cancelHTTP := context.WithTimeout(context.Background(), httpShutdownBudget)
	_ = s.http.Shutdown(httpCtx)
	cancelHTTP()

	mgr.stopReaper()
	mgr.closeEvents()
}
