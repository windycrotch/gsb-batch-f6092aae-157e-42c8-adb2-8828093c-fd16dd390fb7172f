/*
Copyright © 2024 tux <0xtux@pm.me>
*/

package server

import (
	"context"
	"errors"
	"net"
	"sync"

	gonanoid "github.com/matoous/go-nanoid/v2"
	"github.com/rs/zerolog/log"
	"github.com/tuxdotrs/trok/internal/lib"
)

// ErrShuttingDown is returned when a new session is registered while the
// server is already draining.
var ErrShuttingDown = errors.New("server is shutting down")

// Endpoint is one client's public port allocation, created by its HELO
// control connection. It owns the public listener and the CNCT push channel
// back to that control connection. All visitor sessions accepted by the
// listener are registered with the Manager under the endpoint id.
type Endpoint struct {
	id string

	mgr *Manager

	// control is the client's long-lived HELO control connection.
	control net.Conn
	proto   *lib.ProtocolHandler

	listener net.Listener
	port     int

	// notify carries newly registered session ids to the CNCT push loop.
	// It is buffered so the accept loop never blocks on a slow client.
	notify chan string

	ctx    context.Context
	cancel context.CancelFunc

	closeOnce sync.Once
	done      chan struct{} // closed after Close has fully torn the endpoint down
}

// NewEndpoint allocates the public listener for the requested port argument
// (":"+requestedPort; "0" asks the OS for a free port) and registers the
// endpoint with the manager.
func NewEndpoint(mgr *Manager, control net.Conn, proto *lib.ProtocolHandler, requestedPort string) (*Endpoint, error) {
	if requestedPort == "" {
		requestedPort = "0"
	}
	ln, err := net.Listen("tcp", ":"+requestedPort)
	if err != nil {
		return nil, err
	}
	port := ln.Addr().(*net.TCPAddr).Port

	id, err := gonanoid.New(12)
	if err != nil {
		_ = ln.Close()
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	e := &Endpoint{
		id:       id,
		mgr:      mgr,
		control:  control,
		proto:    proto,
		listener: ln,
		port:     port,
		notify:   make(chan string, 256),
		ctx:      ctx,
		cancel:   cancel,
		done:     make(chan struct{}),
	}
	mgr.AddEndpoint(e)

	log.Info().
		Str("endpoint", e.id).
		Int("publicPort", port).
		Str("client", control.RemoteAddr().String()).
		Msg("client requested public port; endpoint listener up")
	return e, nil
}

func (e *Endpoint) ID() string           { return e.id }
func (e *Endpoint) Port() int             { return e.port }
func (e *Endpoint) Addr() string         { return e.listener.Addr().String() }
func (e *Endpoint) Done() <-chan struct{} { return e.done }

// Start launches the accept loop and the CNCT push loop.
func (e *Endpoint) Start() {
	go e.acceptLoop()
	go e.pushLoop()
}

func (e *Endpoint) acceptLoop() {
	for {
		conn, err := e.listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) || e.ctx.Err() != nil {
				return
			}
			log.Error().Err(err).Str("endpoint", e.id).Msg("public listener accept failed")
			return
		}
		enableKeepAlive(conn)

		s, err := e.mgr.RegisterPending(e.id, conn)
		if err != nil {
			_ = conn.Close()
			return
		}

		select {
		case e.notify <- s.ID():
		case <-e.ctx.Done():
			s.closeConns()
			return
		}
	}
}

func (e *Endpoint) pushLoop() {
	for {
		select {
		case id := <-e.notify:
			if err := e.proto.WriteMessage(&lib.Message{CMD: "CNCT", ARG: id}); err != nil {
				log.Info().Err(err).Str("endpoint", e.id).
					Msg("failed to push CNCT to client; closing endpoint")
				e.Close()
				return
			}
		case <-e.ctx.Done():
			return
		}
	}
}

// Close tears the endpoint down exactly once: stops its listener and push
// loop, closes the control connection, and closes every session still pending
// under this endpoint. Already-claimed forwarding sessions are independent and
// are not touched here. Used when the client control connection drops.
func (e *Endpoint) Close() {
	e.closeOnce.Do(func() {
		e.cancel()
		_ = e.listener.Close()
		_ = e.control.Close()
		victims := e.mgr.CloseEndpointPending(e.id)
		log.Info().
			Str("endpoint", e.id).
			Int("publicPort", e.port).
			Int("pendingClosed", len(victims)).
			Msg("endpoint closed")
		close(e.done)
	})
}

// BeginDrain is the shutdown path for an endpoint: it stops accepting new
// visitors on the public listener and closes still-unclaimed sessions, but it
// deliberately KEEPS the HELO control connection open. A well-behaved client
// therefore does not abandon its already-forwarding data sessions while the
// server waits for them to finish inside the drain window.
func (e *Endpoint) BeginDrain() {
	e.cancel()
	_ = e.listener.Close()
	victims := e.mgr.ClosePendingForDrain(e.id)
	if len(victims) > 0 {
		log.Info().Str("endpoint", e.id).Int("publicPort", e.port).
			Int("pendingClosed", len(victims)).
			Msg("endpoint public listener closed; pending sessions released during shutdown")
	}
}

// CloseControl closes the endpoint's HELO control connection after the drain
// window has finished (or sessions were force-closed).
func (e *Endpoint) CloseControl() {
	_ = e.control.Close()
}
