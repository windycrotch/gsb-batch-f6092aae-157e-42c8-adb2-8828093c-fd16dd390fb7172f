package trauth

import (
	"context"
	"crypto/x509"
	"encoding/gob"
	"fmt"
	"net/http"
	"time"
)

// New created a new plugin.
func New(ctx context.Context, next http.Handler, config *Config, name string) (http.Handler, error) {

	logger := NewLogger()
	logger.Printf("booting trauth version: %s", version)

	// parse && validate the configuration we got
	if err := config.Validate(); err != nil {
		return nil, err
	}

	// register our user type
	gob.Register(User{})

	// build the first immutable runtime snapshot (user db, cert pool, epoch)
	state, err := buildState(config, nil)
	if err != nil {
		return nil, err
	}

	t := &Trauth{
		next:      next,
		name:      name,
		config:    config,
		logger:    logger,
		gate:      make(chan struct{}),
		stopWatch: make(chan struct{}),
		watchDone: make(chan struct{}),
		now:       timeNow,
	}
	t.state.Store(state)
	t.startWatcher()

	// the plugin context is cancelled by Traefik on plugin teardown; drain
	// in a background goroutine so ServeHTTP never blocks on it.
	go func() {
		<-ctx.Done()
		if err := t.Shutdown(context.Background()); err != nil {
			logger.Printf("shutdown drain: %s", err)
		}
	}()

	// return the plugin instance
	return t, nil
}

// ServeHTTP implements http.Handler.
func (t *Trauth) ServeHTTP(rw http.ResponseWriter, req *http.Request) {

	// a panic inside the auth flow must never take the host process down.
	// Recover, answer 500 and make sure the in-flight bookkeeping is
	// released exactly once.
	defer func() {
		if r := recover(); r != nil {
			t.logger.Printf("recovered panic while handling request: %v", r)
			http.Error(rw, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		}
	}()

	release, entered := t.enter()
	if !entered {
		// shutting down: new requests never enter the authentication flow.
		rw.Header().Set("Connection", "close")
		rw.Header().Set("Retry-After", "5")
		http.Error(rw, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}
	defer release()

	// rules bypass authentication entirely; the marker lets operators tell
	// this path apart from an authenticated session.
	if skipViaRule(t.config.Rules, req) {
		rw.Header().Set(t.config.AuthHeader, markerRule)
		t.next.ServeHTTP(rw, req)
		return
	}

	now := t.now()

	// capture the immutable snapshot once for the whole request so the
	// decode, verdict and refresh always observe the same epoch, user
	// database and cert pool — a reload mid-request can never split the
	// decision across two configurations.
	state := t.active()

	user, decision := loadSession(state, t.config, req)
	if decision == sessionValid {
		decision = validateSession(user, state, now, t.config)
	}

	switch decision {
	case sessionValid:
		// every accepted access slides the idle timer; the absolute
		// deadline (IssuedAt) is deliberately untouched.
		if err := refreshSession(t, state, user, rw, req, now); err != nil {
			t.logger.Printf("failed to refresh session for %s: %s", user.Username, err)
			http.Error(rw, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
			return
		}

		rw.Header().Set(t.config.AuthHeader, markerSession)
		t.next.ServeHTTP(rw, req)
		return

	case sessionNone:
		// nothing to clean up; fall through to a fresh challenge.

	default:
		// invalid, idle/absolute expired or stale epoch. Expire the cookie
		// and force re-authentication rather than reusing the old identity.
		if t.config.LogUnauthenticated {
			t.logger.Printf("session rejected (%s) for %s to %s%s",
				decision, req.RemoteAddr, req.Host, req.URL.Path)
		}
		clearSession(t, state, rw, req)
	}

	if t.config.LogUnauthenticated {
		t.logger.Printf("unauthenticated request from %s to %s%s", req.RemoteAddr, req.Host, req.URL.Path)
	}

	// check if we can try and do mTLS
	if req.TLS != nil && len(req.TLS.PeerCertificates) > 0 {
		t.tryMTLSAuth(state, rw, req, now)
		return
	}

	// fall back to basic authentication
	t.tryBasicAuth(state, rw, req, now)
}

// tryMTLSAuth will check for any client certificates and validate them.
func (t *Trauth) tryMTLSAuth(state *runtimeState, rw http.ResponseWriter, req *http.Request, now time.Time) {

	// this is an important case. if Roots for Verify() is nil, it will use the
	// system CA pool. avoid that.
	if state.certPool == nil {
		http.Error(rw, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		return
	}

	// check each peer certificate against the configured ca
	for _, cert := range req.TLS.PeerCertificates {
		_, err := cert.Verify(x509.VerifyOptions{
			Roots: state.certPool,
		})

		// an empty error implies a valid certificate
		if err == nil {
			if err := issueSession(t, state, cert.Subject.CommonName, rw, req, now); err != nil {
				t.logger.Printf("failed to save user session data with: %s\n", err)
				http.Error(rw, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
				return
			}

			rw.Header().Set(t.config.AuthHeader, markerMTLS)
			t.logger.Printf("authenticated %s from %s using mTLS", cert.Subject.CommonName, req.RemoteAddr)
			http.Redirect(rw, req, req.URL.RequestURI(), http.StatusFound)

			return
		}
	}

	http.Error(rw, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
}

// tryBasicAuth with prompt for HTTP basic authentication credentials
// and read the response to determine if valid credentials were given
func (t *Trauth) tryBasicAuth(state *runtimeState, rw http.ResponseWriter, req *http.Request, now time.Time) {

	// ensure htpassword is configured. as this is the last auth method we support,
	// return an error http code in case we dont have an htpasswd instance (meaning there
	// are no credentials configured to test to begin with)
	if state.htpasswd == nil {
		http.Error(rw, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		return
	}

	rw.Header().Set("WWW-Authenticate", fmt.Sprintf(`Basic realm="%s"`, t.config.Realm))
	user, pass, ok := req.BasicAuth()

	if !ok {
		http.Error(rw, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		return
	}

	if !state.htpasswd.Match(user, pass) {
		http.Error(rw, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		return
	}

	if err := issueSession(t, state, user, rw, req, now); err != nil {
		t.logger.Printf("failed to save user session data with: %s\n", err)
		http.Error(rw, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}

	rw.Header().Set(t.config.AuthHeader, markerBasic)
	t.logger.Printf("authenticated %s from %s using HTTP Basic authentication", user, req.RemoteAddr)
	http.Redirect(rw, req, req.URL.RequestURI(), http.StatusFound)
}
