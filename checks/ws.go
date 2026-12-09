package checks

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// wsWriteTimeout bounds a single WebSocket write so a stalled connection is
// reaped instead of pinning a writer goroutine forever.
const wsWriteTimeout = 10 * time.Second

// WSResultStream serves the /api/results/ WebSocket endpoint. Every connection
// gets its own Hub subscription and its own writer goroutine path; a write or
// read failure only tears down that one connection. The server process never
// exits because of a subscriber problem.
type WSResultStream struct {
	Hub       *Hub
	Upgrader  websocket.Upgrader
	writeWait time.Duration
}

// NewWSResultStream creates a stream backed by the given hub.
func NewWSResultStream(hub *Hub) *WSResultStream {
	return &WSResultStream{
		Hub: hub,
		Upgrader: websocket.Upgrader{
			// The panel is a local, first-party tool; accept all origins so
			// loopback test clients and the embedded page both work.
			CheckOrigin:       func(r *http.Request) bool { return true },
			HandshakeTimeout:  5 * time.Second,
			EnableCompression: false,
		},
		writeWait: wsWriteTimeout,
	}
}

// ServeHTTP implements http.Handler.
func (s *WSResultStream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	hub := s.Hub
	if hub == nil {
		hub = DefaultManager.Hub
	}

	conn, err := s.Upgrader.Upgrade(w, r, nil)
	if err != nil {
		// The upgrader has already written an HTTP error response. Never panic:
		// a failed handshake must not affect the process or other connections.
		return
	}

	sub := hub.Subscribe()

	var closeOnce sync.Once
	done := make(chan struct{})
	teardown := func() {
		closeOnce.Do(func() {
			close(done)
			_ = conn.Close()
		})
	}

	// Unsubscribe and close after both pumps have stopped.
	defer hub.Unsubscribe(sub)
	defer teardown()

	// Read pump: the panel never sends data, but reading is the only portable
	// way to notice a client that closed/refreshed its connection. Control
	// frames (ping/pong) are handled inside ReadMessage via WriteControl,
	// which is safe to use concurrently with the writer.
	go func() {
		defer teardown()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()

	// Write pump runs on the ServeHTTP goroutine, making it the single writer
	// for this connection (gorilla/websocket allows one concurrent writer).
	for {
		select {
		case item, ok := <-sub.ch:
			if !ok {
				return
			}
			payload, err := json.Marshal(item)
			if err != nil {
				continue
			}
			_ = conn.SetWriteDeadline(time.Now().Add(s.writeWait))
			if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
				// Client gone or connection broken: just end this handler.
				// The deferred teardown unsubscribes the fan-out channel.
				return
			}
		case <-done:
			return
		case <-r.Context().Done():
			return
		}
	}
}
