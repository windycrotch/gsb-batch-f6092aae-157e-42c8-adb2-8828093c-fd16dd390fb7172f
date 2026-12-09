package vodka

import (
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// ErrSSEStreamClosed is returned by SSEContext write methods after the stream
// has been closed, either because the client disconnected or because the
// server terminated it (SSEContext.Close, Engine.CloseAllSSE or Shutdown).
var ErrSSEStreamClosed = errors.New("sse: stream closed")

// sseCloseGrace bounds how long a blocked write may stay in flight after a
// stream is told to close. The requirement is that the server stops writing
// to a gone connection within 2 seconds; the write deadline is the worst-case
// enforcement for writes that are blocked inside the kernel.
const sseCloseGrace = 2 * time.Second

// SSELimiter caps the number of concurrently open SSE streams per client IP.
//
// All streams opened from the same egress IP share one quota. A quota slot is
// occupied only after a stream is successfully opened and is always returned
// exactly once when that stream ends — regardless of whether the end is caused
// by the client disconnecting, the handler returning, or the server closing
// the stream. Requests rejected with HTTP 429 never occupy a slot and never
// create a stream, so they leave nothing behind.
//
// The limiter keeps no state across processes: it is purely in-memory, so a
// restart starts from zero counters.
type SSELimiter struct {
	quota int32

	mu  sync.Mutex
	ips map[string]*ipQuota

	allowed  atomic.Int64
	rejected atomic.Int64
}

// ipQuota holds the live occupancy of one client IP. Entries are deleted
// synchronously when active drops back to zero, so the map cannot grow without
// bound even under sustained connect/disconnect churn.
type ipQuota struct {
	active int32
}

// NewSSELimiter creates a concurrency limiter allowing at most
// maxConcurrentPerIP simultaneously open SSE streams per client IP.
// Non-positive values are clamped to 1.
func NewSSELimiter(maxConcurrentPerIP int) *SSELimiter {
	if maxConcurrentPerIP < 1 {
		maxConcurrentPerIP = 1
	}
	return &SSELimiter{
		quota: int32(maxConcurrentPerIP),
		ips:   make(map[string]*ipQuota),
	}
}

// tryAcquire reserves one quota slot for ip. It returns false (and changes
// nothing) when the IP already holds its full quota.
func (l *SSELimiter) tryAcquire(ip string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	q, ok := l.ips[ip]
	if !ok {
		q = &ipQuota{}
		l.ips[ip] = q
	}
	if q.active >= l.quota {
		return false
	}
	q.active++
	return true
}

// release returns one slot for ip. It is wired to the stream's single close
// path, so every successful acquire is paired with exactly one release.
func (l *SSELimiter) release(ip string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	q, ok := l.ips[ip]
	if !ok {
		return
	}
	if q.active > 0 {
		q.active--
	}
	if q.active == 0 {
		// No live streams for this IP: drop the entry so rejected/short-lived
		// traffic cannot leave map garbage behind.
		delete(l.ips, ip)
	}
}

// Active returns the number of currently open streams counted against ip.
func (l *SSELimiter) Active(ip string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	if q, ok := l.ips[ip]; ok {
		return int(q.active)
	}
	return 0
}

// TotalActive returns the number of currently open streams across all IPs.
func (l *SSELimiter) TotalActive() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	total := 0
	for _, q := range l.ips {
		total += int(q.active)
	}
	return total
}

// SSELimiterStats is a point-in-time snapshot of limiter counters.
type SSELimiterStats struct {
	TotalActive int
	Allowed     int64
	Rejected    int64
}

// Stats returns cumulative allow/reject counters plus current occupancy.
func (l *SSELimiter) Stats() SSELimiterStats {
	return SSELimiterStats{
		TotalActive: l.TotalActive(),
		Allowed:     l.allowed.Load(),
		Rejected:    l.rejected.Load(),
	}
}

// sseStream represents one live SSE connection tracked by the engine.
type sseStream struct {
	id uint64
	rc *http.ResponseController

	closed atomic.Bool

	closeOnce sync.Once
	done      chan struct{} // closed when the stream is finished (client gone or server close)

	// onClose performs registry removal and quota release. It runs exactly
	// once, from finish(), which is itself idempotent.
	onClose func()
}

// finish is the single teardown path for a stream. It is safe to call from
// multiple goroutines (the disconnect watcher, a deferred wrapper call, a
// user-initiated SSEContext.Close) — all cleanup happens exactly once.
func (s *sseStream) finish() {
	s.closeOnce.Do(func() {
		// Block new writes immediately; concurrent SSEContext.Send calls see
		// this flag and return ErrSSEStreamClosed without touching the wire.
		s.closed.Store(true)

		// Unblock any write currently stuck in the kernel. The deadline is
		// the 2s worst-case bound; on loopback/LAN failures usually fire
		// immediately. Works for both HTTP/1.1 and HTTP/2 streams.
		if s.rc != nil {
			_ = s.rc.SetWriteDeadline(time.Now().Add(sseCloseGrace))
		}

		close(s.done)
		if s.onClose != nil {
			s.onClose()
		}
	})
}

// markClosed flags the stream after a write failed so subsequent writes fail
// fast instead of repeatedly hitting a broken connection.
func (s *sseStream) markClosed() {
	s.closed.Store(true)
}

// sseRegistry tracks every live SSE stream of an engine.
type sseRegistry struct {
	mu      sync.Mutex
	streams map[*sseStream]struct{}
	nextID  uint64
}

// add registers a new live stream. releaseQuota (may be nil) is invoked
// exactly once when the stream finishes. The teardown closure captures only
// locals that are assigned once at creation, so calling finish() from another
// goroutine immediately after registration cannot race with request setup.
func (r *sseRegistry) add(w http.ResponseWriter, releaseQuota func()) *sseStream {
	s := &sseStream{
		done: make(chan struct{}),
		rc:   http.NewResponseController(w),
	}
	s.onClose = func() {
		r.remove(s)
		if releaseQuota != nil {
			releaseQuota()
		}
	}

	r.mu.Lock()
	if r.streams == nil {
		r.streams = make(map[*sseStream]struct{})
	}
	r.nextID++
	s.id = r.nextID
	r.streams[s] = struct{}{}
	r.mu.Unlock()
	return s
}

func (r *sseRegistry) remove(s *sseStream) {
	r.mu.Lock()
	delete(r.streams, s)
	r.mu.Unlock()
}

func (r *sseRegistry) active() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.streams)
}

// closeAll finishes every live stream and returns how many were closed.
func (r *sseRegistry) closeAll() int {
	r.mu.Lock()
	streams := make([]*sseStream, 0, len(r.streams))
	for s := range r.streams {
		streams = append(streams, s)
	}
	r.mu.Unlock()

	for _, s := range streams {
		s.finish()
	}
	return len(streams)
}

// ActiveSSE returns the number of currently open SSE streams on this engine.
func (e *Engine) ActiveSSE() int {
	return e.sse.active()
}

// CloseAllSSE terminates every open SSE stream. Each stream's quota slot is
// released and its handler unblocks from SSEContext.Done(). It returns the
// number of streams that were closed. Already-finished streams are not
// counted. Safe to call when no streams are open.
func (e *Engine) CloseAllSSE() int {
	return e.sse.closeAll()
}

// rejectSSE writes a fast 429. It runs before any stream resource is created
// and before any SSE header is written, so a rejected request allocates no
// stream, takes no quota slot and leaves nothing in the registry.
func rejectSSE(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Retry-After", "1")
	w.WriteHeader(http.StatusTooManyRequests)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"success": false,
		"message": "SSE concurrency limit exceeded for this client IP",
	})
}
