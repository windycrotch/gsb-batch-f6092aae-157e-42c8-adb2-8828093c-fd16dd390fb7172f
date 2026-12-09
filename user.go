package trauth

import (
	"net/http"
	"time"
)

// User holds a users session information.
//
// The time fields are unix seconds and are embedded in the signed cookie, so
// every validity decision can be made without any server side session store
// or per-request user database access.
type User struct {
	Username string

	// IssuedAt is the unix second the session was originally created. It
	// never changes and drives the absolute deadline.
	IssuedAt int64

	// LastSeen is the unix second of the most recent accepted request. It
	// is refreshed on every valid access and drives the idle deadline.
	LastSeen int64

	// Epoch ties the session to the credential generation it was minted
	// under. A credential replacement bumps the runtime epoch and renders
	// every older session invalid regardless of its time fields.
	Epoch uint64

	Authenticated bool
}

const cookieKey = `user`

// sessionDecision explains why a session was accepted or rejected.
type sessionDecision int

const (
	sessionNone sessionDecision = iota // no cookie presented
	sessionValid
	sessionInvalid // present but undecodable / malformed
	sessionIdleExpired
	sessionAbsoluteExpired
	sessionEpochExpired
)

func (d sessionDecision) String() string {
	switch d {
	case sessionNone:
		return "none"
	case sessionValid:
		return "valid"
	case sessionInvalid:
		return "invalid"
	case sessionIdleExpired:
		return "idle-expired"
	case sessionAbsoluteExpired:
		return "absolute-expired"
	case sessionEpochExpired:
		return "epoch-expired"
	default:
		return "unknown"
	}
}

// loadSession decodes the session cookie for the request against the supplied
// snapshot. A missing cookie is reported as sessionNone with no error; a
// present but undecodable cookie is sessionInvalid so callers can clear it
// and re-challenge.
func loadSession(state *runtimeState, config *Config, req *http.Request) (User, sessionDecision) {

	session, err := state.cookieStore.Get(req, config.CookieName)
	if err != nil {
		return User{Authenticated: false}, sessionInvalid
	}

	val := session.Values[cookieKey]
	user, ok := val.(User)
	if !ok {
		// distinguish "no session cookie at all" from a present but
		// malformed/empty session cookie by inspecting the named cookie
		// rather than the generic Cookie header (unrelated cookies must not
		// force an invalidation).
		if namedCookie, err := req.Cookie(config.CookieName); err == nil && namedCookie.Value != "" {
			return User{Authenticated: false}, sessionInvalid
		}

		return User{Authenticated: false}, sessionNone
	}

	return user, sessionValid
}

// validateSession applies the idle, absolute and epoch rules against the
// supplied now. It is a pure function of the session, the active snapshot and
// the timestamp, which makes the verdict stable for a whole request and
// therefore impossible to tear under concurrent refreshes.
func validateSession(user User, state *runtimeState, now time.Time, config *Config) sessionDecision {

	if !user.Authenticated {
		return sessionInvalid
	}

	if user.Epoch != state.epoch {
		return sessionEpochExpired
	}

	nowUnix := now.Unix()

	if config.absoluteTimeout > 0 {
		deadline := time.Unix(user.IssuedAt, 0).Add(config.absoluteTimeout).Unix()
		if nowUnix >= deadline {
			return sessionAbsoluteExpired
		}
	}

	if config.idleTimeout > 0 {
		deadline := time.Unix(user.LastSeen, 0).Add(config.idleTimeout).Unix()
		if nowUnix >= deadline {
			return sessionIdleExpired
		}
	}

	return sessionValid
}

// refreshSession slides the idle window forward while preserving the
// original issuance time, so the absolute deadline can never be extended by
// activity. It operates on the snapshot the request already validated
// against, guaranteeing one coherent verdict per request. The refreshed
// cookie is written to the response.
func refreshSession(t *Trauth, state *runtimeState, user User, rw http.ResponseWriter, req *http.Request, now time.Time) error {

	session, _ := state.cookieStore.Get(req, t.config.CookieName)

	user.LastSeen = now.Unix()
	user.Epoch = state.epoch
	user.Authenticated = true

	session.Values[cookieKey] = user
	session.Options.MaxAge = t.refreshMaxAge(user, now)

	return state.cookieStore.Save(req, rw, session)
}

// issueSession mints a brand-new session for a freshly authenticated identity
// using the supplied snapshot.
func issueSession(t *Trauth, state *runtimeState, username string, rw http.ResponseWriter, req *http.Request, now time.Time) error {

	session, _ := state.cookieStore.Get(req, t.config.CookieName)

	nowUnix := now.Unix()
	session.Values[cookieKey] = User{
		Username:      username,
		IssuedAt:      nowUnix,
		LastSeen:      nowUnix,
		Epoch:         state.epoch,
		Authenticated: true,
	}
	session.Options.MaxAge = t.config.cookieMaxAge()

	return state.cookieStore.Save(req, rw, session)
}

// refreshMaxAge bounds the rewritten cookie by the remaining absolute
// lifetime. With no absolute limit the configured cookie Max-Age is reused.
func (t *Trauth) refreshMaxAge(user User, now time.Time) int {

	if t.config.absoluteTimeout <= 0 {
		return t.config.cookieMaxAge()
	}

	deadline := time.Unix(user.IssuedAt, 0).Add(t.config.absoluteTimeout)
	remaining := int(deadline.Sub(now) / time.Second)
	if remaining < 0 {
		remaining = 0
	}

	return remaining
}

// clearSession expires the presented session cookie so an invalidated
// identity cannot be silently reused on subsequent requests.
func clearSession(t *Trauth, state *runtimeState, rw http.ResponseWriter, req *http.Request) {

	session, _ := state.cookieStore.Get(req, t.config.CookieName)
	session.Options.MaxAge = -1
	session.Values = map[interface{}]interface{}{}

	if err := state.cookieStore.Save(req, rw, session); err != nil {
		t.logger.Printf("failed to clear invalid session cookie: %s", err)
	}
}
