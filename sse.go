package vodka

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/julienschmidt/httprouter"
)

// SSEHandlerFunc is the handler signature for Server-Sent Events connections.
type SSEHandlerFunc func(*SSEContext)

// SSEContext wraps an active SSE connection with framework utilities.
// Use Send() to push events and Done() to detect disconnection.
//
// A context is only constructed after the stream's quota slot has been
// acquired. The slot is released automatically when the stream ends; handlers
// never manage quota themselves.
type SSEContext struct {
	Writer  http.ResponseWriter
	flusher http.Flusher
	Keys    map[string]any
	Params  httprouter.Params
	Request *http.Request
	stream  *sseStream
}

// errClosedWrite is the guard every write goes through. It ensures no bytes
// are written after the stream is closed (client disconnect or server-side
// termination) and turns a failed write into stream teardown so quota cannot
// leak when a handler ignores Send's error.
func (sc *SSEContext) errClosedWrite() error {
	if sc.stream != nil && sc.stream.closed.Load() {
		return ErrSSEStreamClosed
	}
	return nil
}

// noteWriteError marks the stream finished after a broken write. finish() is
// idempotent, so this is safe alongside the disconnect watcher and Close().
func (sc *SSEContext) noteWriteError() {
	if sc.stream != nil {
		sc.stream.markClosed()
		sc.stream.finish()
	}
}

// Send pushes a named event with JSON-encoded data to the client.
// Returns ErrSSEStreamClosed (without writing) once the stream has ended, or
// another error if the connection is no longer writable.
//
//	c.Send("update", vodka.M{"value": 42})
func (sc *SSEContext) Send(event string, data any) error {
	if err := sc.errClosedWrite(); err != nil {
		return err
	}
	payload, err := json.Marshal(data)
	if err != nil {
		return err
	}
	if _, err = fmt.Fprintf(sc.Writer, "event: %s\ndata: %s\n\n", event, payload); err != nil {
		sc.noteWriteError()
		return err
	}
	sc.flusher.Flush()
	return nil
}

// SendData pushes data without a named event (browsers receive it as a "message" event).
func (sc *SSEContext) SendData(data any) error {
	if err := sc.errClosedWrite(); err != nil {
		return err
	}
	payload, err := json.Marshal(data)
	if err != nil {
		return err
	}
	if _, err = fmt.Fprintf(sc.Writer, "data: %s\n\n", payload); err != nil {
		sc.noteWriteError()
		return err
	}
	sc.flusher.Flush()
	return nil
}

// SendComment writes an SSE comment line, useful as a keep-alive ping.
func (sc *SSEContext) SendComment(comment string) error {
	if err := sc.errClosedWrite(); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(sc.Writer, ": %s\n\n", comment); err != nil {
		sc.noteWriteError()
		return err
	}
	sc.flusher.Flush()
	return nil
}

// Done returns a channel that is closed when the stream ends — either the
// client disconnects or the server closes the stream (Close, CloseAllSSE,
// Shutdown). Event loops should select on it to stop promptly:
//
//	for {
//	    select {
//	    case <-c.Done():
//	        return
//	    case <-time.After(time.Second):
//	        c.Send("ping", vodka.M{"ts": time.Now()})
//	    }
//	}
func (sc *SSEContext) Done() <-chan struct{} {
	if sc.stream != nil {
		return sc.stream.done
	}
	return sc.Request.Context().Done()
}

// Close terminates this stream from the server side. It stops further writes,
// unbblocks any in-flight write within the 2-second write deadline, releases
// the IP quota slot and unblocks Done(). Safe to call multiple times.
func (sc *SSEContext) Close() {
	if sc.stream != nil {
		sc.stream.finish()
	}
}

// Set stores a value in the context by key.
func (sc *SSEContext) Set(key string, value any) {
	if sc.Keys == nil {
		sc.Keys = make(map[string]any)
	}
	sc.Keys[key] = value
}

// Get retrieves a value previously stored via Set.
func (sc *SSEContext) Get(key string) (value any, exists bool) {
	value, exists = sc.Keys[key]
	return
}

// Param returns a URL path parameter by name.
func (sc *SSEContext) Param(key string) string {
	return sc.Params.ByName(key)
}

// Query returns a URL query parameter by name.
func (sc *SSEContext) Query(key string) string {
	return sc.Request.URL.Query().Get(key)
}

// IP returns the remote address of the client.
func (sc *SSEContext) IP() string {
	return sc.Request.RemoteAddr
}
