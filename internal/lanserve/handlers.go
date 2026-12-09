package lanserve

import (
	"context"
	_ "embed"
	"encoding/json"
	"io"
	"math/rand"
	"net"
	"net/http"
	"strconv"
	"time"
)

//go:embed web/index.html
var indexHTML []byte

const (
	defaultChunk = 25 << 20 // /download default when ?bytes absent
	maxChunk     = 1 << 30  // /download upper bound
)

// payload is a 4MB pseudorandom block streamed repeatedly by /download —
// incompressible so middleboxes can't inflate the measured rate.
var payload = func() []byte {
	b := make([]byte, 4<<20)
	rng := rand.New(rand.NewSource(0x6c616e7365727665)) // "lanserve"
	rng.Read(b)
	return b
}()

// sidHeader carries the session id for clients that prefer a header to a
// query parameter; the query parameter wins when both are present.
const sidHeader = "X-Session-Id"

func newMux(m *Manager) *http.ServeMux {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(indexHTML)
		m.report(r, ReqEvent{Path: "/", Bytes: int64(len(indexHTML))})
	})

	mux.HandleFunc("POST /api/sessions", m.handleCreate)
	mux.HandleFunc("GET /api/sessions", m.handleSnapshot)
	mux.HandleFunc("DELETE /api/sessions", m.handleClose)
	// sendBeacon cannot issue DELETE; offer a POST alias for page-close.
	mux.HandleFunc("POST /api/sessions/close", m.handleClose)

	mux.HandleFunc("GET /ping", m.handlePing)
	mux.HandleFunc("GET /download", m.handleDownload)
	mux.HandleFunc("POST /upload", m.handleUpload)
	return mux
}

// sidFrom extracts the session id from the query string or the
// X-Session-Id header.
func sidFrom(r *http.Request) string {
	if id := r.URL.Query().Get("sid"); id != "" {
		return id
	}
	return r.Header.Get(sidHeader)
}

// authorize resolves the request's session and claims an in-flight slot.
// Every error carries the HTTP status the caller must return — a request
// without a valid, active session is never silently accepted.
func (m *Manager) authorize(r *http.Request) (*Session, context.Context, context.CancelFunc, apiError) {
	if m.shuttingDown.Load() {
		return nil, nil, nil, errStopping
	}
	s, e := m.Get(sidFrom(r))
	if e.status != 0 {
		return nil, nil, nil, e
	}
	if !s.begin() {
		return nil, nil, nil, errClosed
	}
	ctx, cancel := bindCtx(r.Context(), s)
	return s, ctx, cancel, apiError{}
}

// bindCtx ties the request's context to the session lifecycle: cancelling
// the session (reap or shutdown) cancels this context and unwinds any
// transfer bound to it.
func bindCtx(parent context.Context, s *Session) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	stop := context.AfterFunc(s.ctx, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

// ctxReader makes a blocking body Read interruptible when the session ends.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c *ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

func (m *Manager) handleCreate(w http.ResponseWriter, r *http.Request) {
	s, e := m.Create()
	if e.status != 0 {
		writeAPIError(w, e)
		return
	}
	m.emit(ReqEvent{
		Time:      time.Now(),
		ClientIP:  clientIP(r),
		SessionID: s.id,
		Path:      "session",
		Lifecycle: "created",
	})
	writeJSON(w, http.StatusCreated, s.snapshot())
}

func (m *Manager) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	id := sidFrom(r)
	if id == "" {
		writeAPIError(w, errNoSession)
		return
	}
	s := m.sessionByID(id)
	if s == nil {
		writeAPIError(w, errUnknown)
		return
	}
	noStore(w)
	writeJSON(w, http.StatusOK, s.snapshot())
}

func (m *Manager) handleClose(w http.ResponseWriter, r *http.Request) {
	s, closed, e := m.Close(sidFrom(r), reasonCompleted)
	if e.status != 0 {
		writeAPIError(w, e)
		return
	}
	if closed {
		m.emit(ReqEvent{
			Time:      time.Now(),
			ClientIP:  clientIP(r),
			SessionID: s.id,
			Path:      "session",
			Lifecycle: stateCompleted,
		})
	}
	noStore(w)
	writeJSON(w, http.StatusOK, s.snapshot())
}

func (m *Manager) handlePing(w http.ResponseWriter, r *http.Request) {
	s, ctx, cancel, e := m.authorize(r)
	if e.status != 0 {
		writeAPIError(w, e)
		return
	}
	defer s.end()
	defer cancel()

	start := monoNow()
	if err := ctx.Err(); err != nil {
		d := monoSince(start)
		s.record(phasePing, 0, d, true)
		m.report(r, ReqEvent{SessionID: s.id, Path: "/ping", Duration: d, Failed: true})
		writeAPIError(w, errStopping)
		return
	}
	d := monoSince(start)
	s.addPing(d)
	m.report(r, ReqEvent{SessionID: s.id, Path: "/ping", Duration: d})
	noStore(w)
	w.WriteHeader(http.StatusNoContent)
}

func (m *Manager) handleDownload(w http.ResponseWriter, r *http.Request) {
	s, ctx, cancel, e := m.authorize(r)
	if e.status != 0 {
		writeAPIError(w, e)
		return
	}
	defer s.end()
	defer cancel()

	n := int64(defaultChunk)
	if v := r.URL.Query().Get("bytes"); v != "" {
		if parsed, err := strconv.ParseInt(v, 10, 64); err == nil && parsed > 0 {
			n = min(parsed, maxChunk)
		}
	}
	noStore(w)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(n, 10))

	start := monoNow()
	var sent int64
	failed := false
	flusher, _ := w.(http.Flusher)
	for sent < n {
		if err := ctx.Err(); err != nil {
			failed = true
			break
		}
		chunk := payload
		if rem := n - sent; rem < int64(len(chunk)) {
			chunk = chunk[:rem]
		}
		wrote, err := w.Write(chunk)
		sent += int64(wrote)
		if flusher != nil {
			flusher.Flush()
		}
		if err != nil {
			failed = true
			break
		}
	}
	d := monoSince(start)
	s.record(phaseDownload, sent, d, failed)
	m.report(r, ReqEvent{SessionID: s.id, Path: "/download", Bytes: sent, Duration: d, Failed: failed})
}

func (m *Manager) handleUpload(w http.ResponseWriter, r *http.Request) {
	s, ctx, cancel, e := m.authorize(r)
	if e.status != 0 {
		writeAPIError(w, e)
		return
	}
	defer s.end()
	defer cancel()

	start := monoNow()
	n, err := io.Copy(io.Discard, &ctxReader{ctx: ctx, r: r.Body})
	failed := err != nil
	d := monoSince(start)
	s.record(phaseUpload, n, d, failed)
	m.report(r, ReqEvent{SessionID: s.id, Path: "/upload", Bytes: n, Duration: d, Failed: failed})
	noStore(w)
	if failed {
		writeAPIError(w, errStopping)
		return
	}
	w.Header().Set("Content-Type", "text/plain")
	_, _ = w.Write([]byte(strconv.FormatInt(n, 10)))
}

func noStore(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", "no-store")
	// The page and endpoints are same-origin, but some browsers preflight
	// anyway when the page is opened via a different LAN IP than it fetches.
	w.Header().Set("Access-Control-Allow-Origin", "*")
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// report emits a completed-request event for the activity log. Every
// transfer event carries its session id so attribution is unambiguous.
func (m *Manager) report(r *http.Request, ev ReqEvent) {
	ev.Time = time.Now()
	if ev.ClientIP == "" {
		ev.ClientIP = clientIP(r)
	}
	if ev.Duration > 0 && ev.Bytes > 0 {
		ev.RateBps = float64(ev.Bytes) * 8 / ev.Duration.Seconds()
	}
	m.emit(ev)
}
