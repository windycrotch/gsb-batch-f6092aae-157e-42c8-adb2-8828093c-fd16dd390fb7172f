/*
Copyright © 2024 tux <0xtux@pm.me>
*/

package server

import (
	"context"
	"errors"
	"net"
	"strconv"
	"time"

	"github.com/rs/zerolog/log"
	"github.com/tuxdotrs/trok/internal/lib"
)

// Trok is the tunnel server: one control listener accepts both client control
// connections (HELO) and per-session claim connections (ACPT); per-client
// Endpoints own the public visitor listeners and the session registry tracks
// every public connection through its lifecycle.
type Trok struct {
	cfg         Config
	mgr         *Manager
	control     TCPServer
	webServer   *TrokWeb
}

// New constructs a server but does not start listening loops.
func New(cfg Config) (*Trok, error) {
	cfg = cfg.WithDefaults()

	t := &Trok{
		cfg: cfg,
		mgr: NewManager(cfg),
	}
	if err := t.control.Init(cfg.ControlAddr, "Controller"); err != nil {
		return nil, err
	}
	if cfg.WebAddr != "" && cfg.WebAddr != "off" {
		t.webServer = NewTrokWeb(cfg.WebAddr)
	}
	return t, nil
}

// Init preserves the historical zero-value entry point used by early
// callers/tests: it initializes the server with default lifecycle settings
// bound to addr. Prefer New(Config) for explicit timeouts.
func (t *Trok) Init(addr string) error {
	cfg := DefaultConfig()
	cfg.ControlAddr = addr
	built, err := New(cfg)
	if err != nil {
		return err
	}
	*t = *built
	return nil
}

// Stop performs a bounded graceful shutdown. It is the historical counterpart
// of Init and is safe to call from tests/legacy entry points; the signal-driven
// CLI uses StartWithConfig with its hard exit budget.
func (t *Trok) Stop() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = t.Shutdown(ctx)
}

// Manager exposes the session registry (used by tests/observability).
func (t *Trok) Manager() *Manager { return t.mgr }

// ControlAddr returns the actual control listener address (useful with :0).
func (t *Trok) ControlAddr() string { return t.control.Addr() }

// Config returns the resolved configuration.
func (t *Trok) Config() Config { return t.cfg }

// Start launches the control accept loop and the optional web UI.
func (t *Trok) Start() {
	go func() {
		err := t.control.Start(t.ControlConnHandler)
		if err != nil && !errors.Is(err, net.ErrClosed) {
			log.Error().Err(err).Msg("control listener stopped with error")
		}
	}()

	if t.webServer != nil {
		go t.webServer.Start()
	}

	log.Info().
		Str("controlAddr", t.control.Addr()).
		Str("webAddr", t.cfg.WebAddr).
		Dur("pendingTimeout", t.cfg.PendingTimeout).
		Dur("drainTimeout", t.cfg.DrainTimeout).
		Dur("exitBudget", t.cfg.ExitBudget).
		Msg("trok server started")
}

// Shutdown stops accepting new control/public connections immediately, then
// gives active forwarding sessions up to the configured drain window to finish
// naturally. Whatever remains is force-closed. Existing HELO control
// connections stay open through the drain so clients keep their data sessions
// alive; they are closed only after draining. It is safe to call once (and
// tolerates repeated calls from test cleanup).
func (t *Trok) Shutdown(ctx context.Context) error {
	log.Info().Msg("shutdown initiated: rejecting new connections and draining sessions")

	// 1. Flip the registry so late claims/registrations are rejected.
	t.mgr.BeginShutdown()

	// 2. Close the control listener: no new HELO or ACPT connections.
	if err := t.control.Stop(); err != nil && !errors.Is(err, net.ErrClosed) {
		log.Warn().Err(err).Msg("error closing control listener")
	}

	// 3. Stop every client endpoint's public listener (no new visitors) and
	//    release still-unclaimed sessions. HELO control connections remain
	//    open so in-flight forwarding sessions can drain.
	endpoints := t.mgr.SnapshotEndpoints()
	for _, ep := range endpoints {
		ep.BeginDrain()
	}

	// 4. Stop the embedded web UI (best effort).
	if t.webServer != nil {
		t.webServer.Stop()
	}

	// 5. Drain already-forwarding sessions within the bounded window.
	drainCtx, cancel := context.WithTimeout(ctx, t.cfg.DrainTimeout)
	defer cancel()

	if t.mgr.WaitActive(drainCtx) {
		log.Info().Int("active", t.mgr.ActiveCount()).
			Msg("all forwarding sessions finished before the drain window elapsed")
	} else {
		remaining := t.mgr.ActiveCount()
		log.Warn().Int("remaining", remaining).
			Dur("drainTimeout", t.cfg.DrainTimeout).
			Msg("drain window elapsed; force-closing unfinished sessions")
		t.mgr.ForceCloseActive()
		// Let the relay goroutines unwind and run their Finish cleanup.
		select {
		case <-time.After(250 * time.Millisecond):
		case <-ctx.Done():
		}
	}

	// 6. Drain complete: release the long-lived HELO control connections.
	for _, ep := range endpoints {
		ep.CloseControl()
	}

	log.Info().
		Interface("stats", t.mgr.Stats()).
		Msg("trok server stopped")
	return nil
}

// ControlConnHandler is the accept handler for every connection to the control
// port. The first protocol message decides the role:
//   - HELO: a long-lived client control connection that owns a public port;
//   - ACPT: a per-session claim connection carrying one tunnel afterwards.
func (t *Trok) ControlConnHandler(conn net.Conn) {
	enableKeepAlive(conn)
	p := lib.InitProtocolHandler(conn)

	first, err := p.ReadMessage()
	if err != nil {
		_ = conn.Close()
		return
	}

	switch first.CMD {
	case "HELO":
		t.handleHELO(conn, p, first)
	case "ACPT":
		t.handleACPT(conn, p, first)
	default:
		log.Warn().Str("cmd", first.CMD).Str("remote", conn.RemoteAddr().String()).
			Msg("first message on control connection is neither HELO nor ACPT")
		_ = p.WriteMessage(&lib.Message{CMD: "ERR", ARG: "UNKNOWN_COMMAND"})
		_ = conn.Close()
	}
}

// handleHELO allocates the client's public port, replies EHLO with the actual
// port, starts the endpoint loops, and watches the control connection for
// disconnect. When the control connection drops the endpoint (and all its
// unclaimed sessions) is torn down; other endpoints are unaffected.
func (t *Trok) handleHELO(conn net.Conn, p *lib.ProtocolHandler, m *lib.Message) {
	log.Info().Str("cmd", m.CMD).Str("requestedPort", m.ARG).
		Str("remote", conn.RemoteAddr().String()).Msg("HELO from client")

	ep, err := NewEndpoint(t.mgr, conn, p, m.ARG)
	if err != nil {
		log.Error().Err(err).Str("requestedPort", m.ARG).
			Msg("failed to allocate public listener for HELO")
		_ = p.WriteMessage(&lib.Message{CMD: "ERR", ARG: "ADDRESS_UNAVAILABLE"})
		_ = conn.Close()
		return
	}

	if err := p.WriteMessage(&lib.Message{CMD: "EHLO", ARG: strconv.Itoa(ep.Port())}); err != nil {
		log.Error().Err(err).Msg("failed to send EHLO; closing endpoint")
		ep.Close()
		return
	}

	ep.Start()

	// The HELO control connection is server->client CNCT push channel. Keep
	// reading so a client disconnect is detected immediately (Read returns
	// EOF/RST) and triggers endpoint cleanup. Any further messages are not part
	// of the protocol and are ignored.
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		for {
			if _, err := p.ReadMessage(); err != nil {
				log.Info().Err(err).Str("endpoint", ep.ID()).
					Msg("client control connection closed; releasing its unclaimed sessions")
				ep.Close()
				return
			}
		}
	}()

	<-ep.Done()
	<-readDone
}

// handleACPT claims the session id and runs the bidirectional relay between
// the visitor connection and this claim connection.
func (t *Trok) handleACPT(conn net.Conn, p *lib.ProtocolHandler, m *lib.Message) {
	log.Info().Str("cmd", m.CMD).Str("session", m.ARG).
		Str("remote", conn.RemoteAddr().String()).Msg("ACPT claim attempt")

	s, ok := t.mgr.Claim(m.ARG, conn)
	if !ok {
		// Unknown id, already claimed (duplicate claim), expired/reaped, or
		// server shutting down. Reject this claim connection; the visitor
		// side has already been closed by the reaper/cleanup when relevant.
		log.Warn().Str("session", m.ARG).
			Msg("ACPT rejected: session unknown, already claimed, expired, or shutting down")
		_ = conn.Close()
		return
	}

	// Use the protocol handler's buffered reader for the client->visitor
	// direction: it may already hold bytes buffered past the ACPT line.
	lib.Relay(s.PublicConn(), s.PublicConn(), conn, p.Reader())

	t.mgr.Finish(s)
}
