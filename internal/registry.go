package tfaps

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"sync"
	"time"
)

// Login-flow / session registry.
//
// The gateway is intentionally stateful for two security properties that the
// signed cookie alone cannot provide:
//
//  1. A login flow (identified by the Plex pin id carried in the CSRF cookie)
//     is consumed exactly once. Concurrent callbacks for the same flow race a
//     compare-and-claim; exactly one caller performs the provider exchange.
//  2. A browser may have several in-flight login flows (multiple tabs). Once one
//     flow has successfully committed a session for a browser slot, later
//     successful callbacks for the same slot are rejected instead of overwriting
//     the auth cookie. Logout revokes the issued cookie tokens and sessions,
//     so a replayed old cookie value is denied until its natural expiry.
//
// All state is in-memory, bounded in size and swept by a background janitor so
// the hot authentication path never accumulates per-request records.

var (
	// ErrSlotOccupied is returned when a login commits for a browser/domain
	// slot that already has a live session (a concurrent sibling callback).
	ErrSlotOccupied = errors.New("another login for this browser already completed")
)

const (
	// flowTTL bounds how long a pending/processed login flow is remembered.
	// It covers the time a user spends approving the Plex login page.
	flowTTL = 10 * time.Minute

	// registry sweep cadence.
	registrySweepInterval = 30 * time.Second

	// Hard capacity caps. Even under a callback flood the maps cannot grow
	// without bound; oldest entries are evicted when a cap is crossed.
	maxFlowsEntries   = 100000
	maxSessionEntries = 100000
	maxRevokedEntries = 100000
)

// FlowState is the lifecycle state of a single login flow (one Plex pin).
type FlowState int

const (
	// FlowPending: flow created, no callback has claimed it yet.
	FlowPending FlowState = iota
	// FlowProcessing: one callback won the one-time claim and is exchanging
	// the code / querying Plex.
	FlowProcessing
	// FlowSucceeded: provider checks passed and a session was committed.
	FlowSucceeded
	// FlowFailed: the callback failed (token/user/access error); the flow may
	// be retried by a later callback claim or abandoned via a fresh login.
	FlowFailed
	// FlowRejected: the callback was an explicit loser (duplicate claim or
	// lost the browser-slot commit race).
	FlowRejected
)

// String returns a stable human-readable state name for logging.
func (s FlowState) String() string {
	switch s {
	case FlowPending:
		return "pending"
	case FlowProcessing:
		return "processing"
	case FlowSucceeded:
		return "succeeded"
	case FlowFailed:
		return "failed"
	case FlowRejected:
		return "rejected"
	default:
		return "unknown"
	}
}

// LoginFlow tracks one login attempt identified by its Plex pin id.
type LoginFlow struct {
	ID    string
	PinID string
	// BrowserID is the stable _bid cookie value when the browser presented one.
	// Empty for callbacks driven without the browser cookie; the slot then
	// falls back to the cookie domain scope.
	BrowserID    string
	Redirect     string
	CookieDomain string

	State     FlowState
	CreatedAt time.Time
	ExpiresAt time.Time
	UpdatedAt time.Time

	// Result linkage, populated on terminal success/failure.
	Email     string
	SessionID string
	TokenHash string
}

// Session is a server-side authenticated session bound to an issued auth cookie.
type Session struct {
	ID string
	// TokenHash is sha256 of the exact auth-cookie value (the bearer token).
	TokenHash string
	BrowserID string
	Email     string
	Domain    string

	IssuedAt  time.Time
	ExpiresAt time.Time

	// Revoked is set by logout. The token hash also lands in the revoked
	// tombstones so denial survives even after the session record is swept.
	Revoked bool
}

// LogoutRequest carries the credential correlation available on a logout call.
type LogoutRequest struct {
	// AuthCookieValue is the raw _forward_auth cookie value, if present.
	AuthCookieValue string
	// BrowserID is the _bid cookie value, if present.
	BrowserID string
	// Domain is the cookie domain derived from the request.
	Domain string
	// CookieTTL is the configured auth-cookie lifetime (tombstone TTL).
	CookieTTL time.Duration
}

// Registry is a concurrency-safe collection of flows, sessions and revocations.
type Registry struct {
	mu sync.Mutex

	flows    map[string]*LoginFlow
	sessions map[string]*Session  // session id -> session
	tokens   map[string]*Session  // auth-cookie token hash -> session
	revoked  map[string]time.Time // token hash -> tombstone expiry
	slots    map[string]string    // browser/domain slot key -> session id

	maxFlows    int
	maxSessions int
	maxRevoked  int

	now       func() time.Time
	stopCh    chan struct{}
	closeOnce sync.Once
}

// NewRegistry creates an empty registry and starts its background sweeper.
func NewRegistry() *Registry {
	r := &Registry{
		flows:       make(map[string]*LoginFlow),
		sessions:    make(map[string]*Session),
		tokens:      make(map[string]*Session),
		revoked:     make(map[string]time.Time),
		slots:       make(map[string]string),
		maxFlows:    maxFlowsEntries,
		maxSessions: maxSessionEntries,
		maxRevoked:  maxRevokedEntries,
		now:         time.Now,
		stopCh:      make(chan struct{}),
	}
	go r.janitor()
	return r
}

// Close stops the background sweeper. Safe to call multiple times.
func (r *Registry) Close() {
	r.closeOnce.Do(func() { close(r.stopCh) })
}

func (r *Registry) janitor() {
	ticker := time.NewTicker(registrySweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			r.Sweep()
		}
	}
}

// Sweep removes expired flows/sessions/tombstones and stale slot pointers.
// It is safe for concurrent use and is also invoked by tests.
func (r *Registry) Sweep() {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()

	for id, f := range r.flows {
		if !f.ExpiresAt.After(now) {
			delete(r.flows, id)
		}
	}
	for id, s := range r.sessions {
		if !s.ExpiresAt.After(now) || s.Revoked {
			// Keep the revocation tombstone (keyed by token hash) so a logged-out
			// cookie stays denied until its original expiry. Only drop the token
			// index when it still points at THIS session: a fast re-login can mint
			// the same deterministic cookie value and repoint the hash at a newer
			// live session.
			delete(r.sessions, id)
			if cur, ok := r.tokens[s.TokenHash]; ok && cur == s {
				delete(r.tokens, s.TokenHash)
			}
		}
	}
	for h, exp := range r.revoked {
		if !exp.After(now) {
			delete(r.revoked, h)
		}
	}
	for key, sid := range r.slots {
		s, ok := r.sessions[sid]
		if !ok || s.Revoked || !s.ExpiresAt.After(now) {
			delete(r.slots, key)
		}
	}
}

// CreateFlow records a freshly initiated login flow (one per Plex pin).
func (r *Registry) CreateFlow(pinID, browserID, redirect, domain string) *LoginFlow {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	f := &LoginFlow{
		ID:           pinID,
		PinID:        pinID,
		BrowserID:    browserID,
		Redirect:     redirect,
		CookieDomain: domain,
		State:        FlowPending,
		CreatedAt:    now,
		ExpiresAt:    now.Add(flowTTL),
		UpdatedAt:    now,
	}
	r.flows[pinID] = f
	r.evictFlowsLocked()
	return f
}

// ClaimFlow atomically reserves the single callback-processing right for a
// pin. A pin absent from the registry is adopted from the CSRF cookie so that
// callbacks driven directly (or after a restart) still follow the same
// one-shot state machine.
//
// claimed is true exactly for the caller that should perform the provider
// exchange. Concurrent duplicate callbacks receive claimed=false and must be
// rejected without issuing any cookie. state is the flow state observed under
// the lock (a value snapshot safe to log after the call returns).
func (r *Registry) ClaimFlow(pinID, redirect, browserID, domain string) (f *LoginFlow, claimed bool, state FlowState) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()

	f, ok := r.flows[pinID]
	if !ok {
		f = &LoginFlow{
			ID:           pinID,
			PinID:        pinID,
			BrowserID:    browserID,
			Redirect:     redirect,
			CookieDomain: domain,
			State:        FlowPending,
			CreatedAt:    now,
			ExpiresAt:    now.Add(flowTTL),
			UpdatedAt:    now,
		}
		r.flows[pinID] = f
		r.evictFlowsLocked()
	}

	switch f.State {
	case FlowPending, FlowFailed:
		f.State = FlowProcessing
		f.UpdatedAt = now
		// Correlation hints from the actual callback take precedence when the
		// flow was adopted or the browser cookie only appears on the callback.
		if browserID != "" {
			f.BrowserID = browserID
		}
		if domain != "" {
			f.CookieDomain = domain
		}
		// Server-initiated flows already carry the authoritative redirect.
		// Adopted flows (callback with an unknown pin) take the CSRF value.
		if f.Redirect == "" && redirect != "" {
			f.Redirect = redirect
		}
		return f, true, f.State
	default: // FlowProcessing, FlowSucceeded, FlowRejected
		return f, false, f.State
	}
}

// MarkFlowFailed records that the claimed callback failed after claiming.
func (r *Registry) MarkFlowFailed(pinID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if f, ok := r.flows[pinID]; ok && f.State == FlowProcessing {
		f.State = FlowFailed
		f.UpdatedAt = r.now()
	}
}

// MarkFlowRejected marks a flow that lost an ownership/slot race.
func (r *Registry) MarkFlowRejected(pinID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if f, ok := r.flows[pinID]; ok {
		f.State = FlowRejected
		f.UpdatedAt = r.now()
	}
}

// CommitSession atomically publishes the single winning session for the
// flow's browser slot. It must be called only after every provider check
// (token exchange, user lookup, server membership) has succeeded and the auth
// cookie value has been generated.
//
// browserID is the correlation id actually presented on the callback request
// (the _bid cookie). When empty the slot falls back to domain+email so that
// concurrent callbacks from cookie-less drivers for the same user/site still
// collapse to one winner.
//
// If the slot already holds a live session, ErrSlotOccupied is returned and
// the caller must reject the callback and must not set an auth cookie.
func (r *Registry) CommitSession(f *LoginFlow, email, cookieValue, domain, browserID string, ttl time.Duration) (*Session, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()

	slotKey := slotKeyFor(browserID, domain, email)
	if sid, ok := r.slots[slotKey]; ok {
		if existing, ok := r.sessions[sid]; ok && !existing.Revoked && existing.ExpiresAt.After(now) {
			return nil, ErrSlotOccupied
		}
		delete(r.slots, slotKey)
	}

	sid := newRandomID()
	tokenHash := hashCookieValue(cookieValue)
	s := &Session{
		ID:        sid,
		TokenHash: tokenHash,
		BrowserID: browserID,
		Email:     email,
		Domain:    domain,
		IssuedAt:  now,
		ExpiresAt: now.Add(ttl),
	}
	r.sessions[sid] = s
	r.tokens[tokenHash] = s
	r.slots[slotKey] = sid

	f.State = FlowSucceeded
	f.UpdatedAt = now
	f.Email = email
	f.SessionID = sid
	f.TokenHash = tokenHash

	r.evictSessionsLocked()
	r.evictRevokedLocked()
	return s, nil
}

// CheckAuthCookie applies the stateful revocation gate to a cryptographically
// valid auth cookie value.
//
// The token index is authoritative and always points at the most recently
// committed session for that exact cookie value. The legacy signed cookie
// format has second-resolution expiry and no per-issuance nonce, so a logout
// followed by a fast re-login can mint the same cookie string; the new live
// session must supersede the old revocation.
//
// A token with a registered session is allowed only while that session is
// live and not revoked. A token without a session record is checked against
// the revocation tombstones (saved old-cookie replay after its session record
// was swept) and otherwise falls back to the signed-cookie trust model; the
// HMAC and expiry checks already passed before this call.
func (r *Registry) CheckAuthCookie(cookieValue string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	h := hashCookieValue(cookieValue)

	if s, ok := r.tokens[h]; ok {
		if s.Revoked || !s.ExpiresAt.After(now) {
			return false
		}
		return true
	}

	if exp, ok := r.revoked[h]; ok {
		if exp.After(now) {
			return false
		}
		delete(r.revoked, h)
	}
	return true
}

// Logout revokes the credential presented by a logout request: the exact auth
// cookie token and, when a browser id is available, every session previously
// issued to that browser. Revoked token hashes are retained as tombstones for
// the cookie lifetime so saved old cookie values cannot be replayed.
func (r *Registry) Logout(req LogoutRequest) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	ttl := req.CookieTTL
	if ttl <= 0 {
		ttl = 12 * time.Hour
	}

	if req.AuthCookieValue != "" {
		h := hashCookieValue(req.AuthCookieValue)
		r.revoked[h] = now.Add(ttl)
		if s, ok := r.tokens[h]; ok {
			r.revokeSessionLocked(s, now)
		}
		r.evictRevokedLocked()
	}

	if req.BrowserID != "" {
		for _, s := range r.sessions {
			if s.BrowserID == req.BrowserID && !s.Revoked {
				r.revoked[s.TokenHash] = s.ExpiresAt
				r.revokeSessionLocked(s, now)
			}
		}
		delete(r.slots, browserSlotKey(req.BrowserID))
		r.evictRevokedLocked()
	}
}

func (r *Registry) revokeSessionLocked(s *Session, now time.Time) {
	s.Revoked = true
	if _, ok := r.revoked[s.TokenHash]; !ok {
		exp := s.ExpiresAt
		if !exp.After(now) {
			exp = now.Add(time.Hour)
		}
		r.revoked[s.TokenHash] = exp
	}
	for key, sid := range r.slots {
		if sid == s.ID {
			delete(r.slots, key)
		}
	}
}

// Counts returns current map sizes (primarily for tests/diagnostics).
func (r *Registry) Counts() (flows, sessions, revoked, slots int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.flows), len(r.sessions), len(r.revoked), len(r.slots)
}

func slotKeyFor(browserID, domain, email string) string {
	if browserID != "" {
		return browserSlotKey(browserID)
	}
	// No browser correlation cookie: scope the contention slot to the site
	// and the authenticated user so concurrent tab logins of the same user
	// still collapse while different users are unaffected.
	return userDomainSlotKey(domain, email)
}

func browserSlotKey(browserID string) string { return "b:" + browserID }
func userDomainSlotKey(domain, email string) string {
	return "u:" + domain + "|" + email
}

func hashCookieValue(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

// newRandomID returns a 256-bit random hex identifier.
func newRandomID() string {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		// crypto/rand failing means the platform is broken; there is no sane
		// fallback for security identifiers.
		panic("crypto/rand unavailable: " + err.Error())
	}
	return hex.EncodeToString(b)
}

// evictFlowsLocked drops the oldest expired-or-oldest flows when over cap.
// Callers must hold r.mu.
func (r *Registry) evictFlowsLocked() {
	for len(r.flows) > r.maxFlows {
		var oldestID string
		var oldest time.Time
		first := true
		for id, f := range r.flows {
			if first || f.CreatedAt.Before(oldest) {
				oldestID, oldest, first = id, f.CreatedAt, false
			}
		}
		delete(r.flows, oldestID)
	}
}

func (r *Registry) evictSessionsLocked() {
	for len(r.sessions) > r.maxSessions {
		var oldestID string
		var oldest time.Time
		first := true
		for id, s := range r.sessions {
			if first || s.IssuedAt.Before(oldest) {
				oldestID, oldest, first = id, s.IssuedAt, false
			}
		}
		if s, ok := r.sessions[oldestID]; ok {
			if s.TokenHash != "" {
				if cur, ok := r.tokens[s.TokenHash]; ok && cur == s {
					delete(r.tokens, s.TokenHash)
				}
			}
			for key, sid := range r.slots {
				if sid == oldestID {
					delete(r.slots, key)
				}
			}
		}
		delete(r.sessions, oldestID)
	}
}

func (r *Registry) evictRevokedLocked() {
	for len(r.revoked) > r.maxRevoked {
		var oldestH string
		var oldest time.Time
		first := true
		for h, exp := range r.revoked {
			if first || exp.Before(oldest) {
				oldestH, oldest, first = h, exp, false
			}
		}
		delete(r.revoked, oldestH)
	}
}
