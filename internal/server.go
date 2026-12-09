package tfaps

import (
	"context"
	"errors"
	"net/http"
	"net/url"

	"github.com/sirupsen/logrus"
	muxhttp "github.com/traefik/traefik/v2/pkg/muxer/http"
)

// Server contains the muxer, configuration and the in-memory login/session
// registries that make callback ownership and logout revocation enforceable.
type Server struct {
	muxer *muxhttp.Muxer
	cfg   *Config
	reg   *Registry
	plex  *PlexClient

	// ctx is canceled when the process begins graceful shutdown; it is used as
	// the base context for incoming requests so in-flight Plex calls abort.
	ctx    context.Context
	cancel context.CancelFunc
}

// NewServer creates a new server object using the global parsed config and
// builds the muxer.
func NewServer() *Server {
	return NewServerWithConfig(config)
}

// NewServerWithConfig creates a server bound to an explicit config. It is the
// entry point used by tests and embedders that do not rely on the global
// config variable.
func NewServerWithConfig(cfg *Config) *Server {
	if cfg == nil {
		cfg = config
	}
	s := &Server{
		cfg:  cfg,
		reg:  NewRegistry(),
		plex: NewPlexClientForConfig(cfg),
		ctx:  context.Background(),
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.buildRoutes()
	return s
}

// Context returns the server lifecycle context (canceled on shutdown).
func (s *Server) Context() context.Context {
	return s.ctx
}

// Registry exposes the flow/session registry (primarily for tests/diagnostics).
func (s *Server) Registry() *Registry {
	return s.reg
}

// BeginShutdown signals in-flight work to abort. It does not wait for handlers;
// the HTTP server's Shutdown provides the drain with a deadline.
func (s *Server) BeginShutdown() {
	if s.cancel != nil {
		s.cancel()
	}
}

// Close releases background resources (registry janitor).
func (s *Server) Close() {
	s.reg.Close()
}

// Handler returns the root HTTP handler (RootHandler) as an http.Handler.
func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(s.RootHandler)
}

func (s *Server) buildRoutes() {
	var err error
	s.muxer, err = muxhttp.NewMuxer()
	if err != nil {
		log.Fatal(err)
	}

	// Let's build a muxer
	for name, rule := range s.cfg.Rules {
		matchRule := rule.formattedRule()
		if rule.Action == "allow" {
			_ = s.muxer.AddRoute(matchRule, 1, s.AllowHandler(name))
		} else {
			_ = s.muxer.AddRoute(matchRule, 1, s.AuthHandler(name))
		}
	}

	// Add callback handler
	s.muxer.Handle(s.cfg.Path, s.AuthCallbackHandler())

	// Add logout handler
	s.muxer.Handle(s.cfg.Path+"/logout", s.LogoutHandler())

	// Add a default handler
	if s.cfg.DefaultAction == "allow" {
		s.muxer.NewRoute().Handler(s.AllowHandler("default"))
	} else {
		s.muxer.NewRoute().Handler(s.AuthHandler("default"))
	}
}

// RootHandler Overwrites the request method, host and URL with those from the
// forwarded request so it's correctly routed by mux
func (s *Server) RootHandler(w http.ResponseWriter, r *http.Request) {
	// Modify request
	r.Method = r.Header.Get("X-Forwarded-Method")
	r.Host = r.Header.Get("X-Forwarded-Host")

	// Read URI from header if we're acting as forward auth middleware
	if _, ok := r.Header["X-Forwarded-Uri"]; ok {
		r.URL, _ = url.Parse(r.Header.Get("X-Forwarded-Uri"))
	}

	// Pass to mux
	s.muxer.ServeHTTP(w, r)
}

// AllowHandler Allows requests
func (s *Server) AllowHandler(rule string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.logger(r, "Allow", rule, "Allowing request")
		w.WriteHeader(200)
	}
}

// AuthHandler Authenticates requests
func (s *Server) AuthHandler(rule string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Logging setup
		logger := s.logger(r, "Auth", rule, "Authenticating request")

		// Get auth cookie
		c, err := r.Cookie(s.cfg.CookieName)
		if err != nil {
			s.authRedirect(logger, w, r)
			return
		}

		// Validate cookie signature/format/expiry
		email, err := validateCookieWithConfig(s.cfg, r, c)
		if err != nil {
			if err.Error() == "Cookie has expired" {
				logger.Info("Cookie has expired")
				s.authRedirect(logger, w, r)
			} else {
				logger.WithField("error", err).Warn("Invalid cookie")
				http.Error(w, "Not authorized", http.StatusUnauthorized)
			}
			return
		}

		// Stateful revocation/session gate: a cookie revoked by logout (or
		// backed by a revoked/expired server session) is rejected even if its
		// signature and expiry are still valid.
		if !s.reg.CheckAuthCookie(c.Value) {
			logger.WithField("email", Sanitize(email)).Warn("Cookie belongs to a revoked or expired session")
			http.Error(w, "Not authorized", http.StatusUnauthorized)
			return
		}

		// Validate user against whitelist/domains
		valid := validateEmailWithConfig(s.cfg, email, rule)
		if !valid {
			logger.WithField("email", Sanitize(email)).Warn("Invalid email")
			http.Error(w, "Not authorized", http.StatusUnauthorized)
			return
		}

		// Valid request
		logger.Debug("Allowing valid request")
		w.Header().Set("X-Forwarded-User", email)
		w.WriteHeader(200)
	}
}

// AuthCallbackHandler Handles auth callback request
func (s *Server) AuthCallbackHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Logging setup
		logger := s.logger(r, "AuthCallback", "default", "Handling callback")

		// Check for CSRF cookie
		c, err := r.Cookie(s.cfg.CSRFCookieName)
		if err != nil {
			logger.Info("Missing csrf cookie")
			http.Error(w, "Not authorized", http.StatusUnauthorized)
			return
		}

		// Validate CSRF cookie structure and extract the pin/redirect state
		valid, pinId, redirect, err := ValidateCSRFCookie(c)
		if !valid {
			logger.WithFields(logrus.Fields{
				"error":       err,
				"csrf_cookie": Sanitize(c.String()),
			}).Warn("Error validating csrf cookie")
			http.Error(w, "Not authorized", http.StatusUnauthorized)
			return
		}

		browserID := browserIDFromRequest(s.cfg, r)
		domain := cookieDomainWithConfig(s.cfg, r)

		// Claim the one-time result right for this login flow. The registry
		// binds the callback pin to a server-tracked flow and guarantees that
		// concurrent callbacks for the same flow have exactly one winner.
		flow, claimed, flowState := s.reg.ClaimFlow(pinId, redirect, browserID, domain)
		if !claimed {
			logger.WithFields(logrus.Fields{
				"pin":   Sanitize(pinId),
				"state": flowState.String(),
			}).Warn("Rejecting duplicate callback for an already consumed login flow")
			// Explicit rejection: never overwrite an existing session/cookie.
			http.Error(w, "Login flow already completed", http.StatusConflict)
			return
		}

		// Snapshot the redirect target for this handler goroutine; the flow
		// record remains owned by the registry.
		redirectTarget := flow.Redirect
		flowBrowserID := flow.BrowserID

		// Clear CSRF cookie as soon as the state has been claimed. The flow
		// record (not the cookie) is now the source of truth for this attempt.
		http.SetCookie(w, clearCSRFCookieWithConfig(s.cfg, r, c))

		// Bound every provider step to the request/lifecycle context so a
		// shutdown cancels in-flight callbacks instead of completing late.
		ctx := r.Context()

		// Exchange code for token. Any failure here must leave no login state.
		token, err := s.plex.GetToken(ctx, logger, pinId)
		if err != nil {
			s.reg.MarkFlowFailed(pinId)
			logger.WithField("error", err).Error("Code exchange failed with provider")
			http.Error(w, "Service unavailable", http.StatusServiceUnavailable)
			return
		}

		// Get user
		user, err := s.plex.GetUser(ctx, logger, token)
		if err != nil {
			s.reg.MarkFlowFailed(pinId)
			logger.WithField("error", err).Error("Error getting user")
			http.Error(w, "Service unavailable", http.StatusServiceUnavailable)
			return
		}

		// Verify that the user is a member of the configured server
		if len(s.cfg.ServerIdentifier) > 0 {
			accessTier, err := s.plex.GetAccessTier(ctx, logger, token)
			if err != nil {
				s.reg.MarkFlowFailed(pinId)
				logger.WithField("error", err).WithField("user", user.Email).Error("Error getting access tier")
				http.Error(w, "Service unavailable", http.StatusServiceUnavailable)
				return
			}
			if accessTier == NoAccess {
				s.reg.MarkFlowFailed(pinId)
				logger.WithField("user", user.Email).Info("User unauthorized")
				http.Error(w, "Forbidden", http.StatusForbidden)
				return
			}
			logger.WithField("user", user.Email).WithField("access_tier", accessTier).Info("User authorized")
		}

		// All checks passed: mint the signed auth cookie first, then commit the
		// session atomically against the browser slot. The commit is the single
		// linearization point for session ownership.
		authCookie := makeCookieWithConfig(s.cfg, r, user.Email)

		session, err := s.reg.CommitSession(flow, user.Email, authCookie.Value, authCookie.Domain, browserID, s.cfg.Lifetime)
		if errors.Is(err, ErrSlotOccupied) {
			s.reg.MarkFlowRejected(pinId)
			logger.WithFields(logrus.Fields{
				"pin":  Sanitize(pinId),
				"user": user.Email,
			}).Warn("Concurrent login for this browser already completed; rejecting callback")
			// Do NOT set the auth cookie: the winning callback owns the session.
			http.Error(w, "Another login for this browser already completed", http.StatusConflict)
			return
		}
		if err != nil {
			s.reg.MarkFlowFailed(pinId)
			logger.WithField("error", err).Error("Failed to commit session")
			http.Error(w, "Service unavailable", http.StatusServiceUnavailable)
			return
		}

		// Persist the browser correlation id on the callback response so future
		// logouts can revoke every session issued to this browser.
		if flowBrowserID != "" {
			http.SetCookie(w, makeBrowserCookieWithConfig(s.cfg, r, flowBrowserID))
		}

		// Install the session credential only after the registry commit succeeded.
		http.SetCookie(w, authCookie)
		logger.WithFields(logrus.Fields{
			"redirect": Sanitize(redirectTarget),
			"user":     user.Email,
			"session":  session.ID,
		}).Info("Successfully generated auth cookie, redirecting user.")

		// Redirect to the server-stored (unforgeable) post-login target.
		http.Redirect(w, r, redirectTarget, http.StatusTemporaryRedirect)
	}
}

// LogoutHandler logs a user out and revokes all sessions previously issued to
// the presenting browser, including the exact saved cookie value.
func (s *Server) LogoutHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		logger := s.logger(r, "Logout", "default", "Handling logout")

		// Collect credentials before clearing cookies.
		authValue := ""
		if c, err := r.Cookie(s.cfg.CookieName); err == nil {
			authValue = c.Value
		}
		browserID := browserIDFromRequest(s.cfg, r)
		domain := cookieDomainWithConfig(s.cfg, r)

		// Server-side revocation: old cookie values fail the auth gate even if
		// the browser never sends the cleared cookie again.
		s.reg.Logout(LogoutRequest{
			AuthCookieValue: authValue,
			BrowserID:       browserID,
			Domain:          domain,
			CookieTTL:       s.cfg.Lifetime,
		})

		// Clear browser cookies.
		http.SetCookie(w, clearCookieWithConfig(s.cfg, r))
		http.SetCookie(w, clearBrowserCookieWithConfig(s.cfg, r))
		if c, err := r.Cookie(s.cfg.CSRFCookieName); err == nil {
			http.SetCookie(w, clearCSRFCookieWithConfig(s.cfg, r, c))
		}

		logger.Info("Logged out user and revoked sessions")

		if s.cfg.LogoutRedirect != "" {
			http.Redirect(w, r, s.cfg.LogoutRedirect, http.StatusTemporaryRedirect)
		} else {
			http.Error(w, "You have been logged out", http.StatusUnauthorized)
		}
	}
}

func (s *Server) authRedirect(logger *logrus.Entry, w http.ResponseWriter, r *http.Request) {
	// Error indicates no cookie, request pin
	pin, err := s.plex.GetPin(r.Context(), logger)
	if err != nil {
		logger.WithField("error", err).Error("Error retrieving pin")
		http.Error(w, "Service unavailable", http.StatusServiceUnavailable)
		return
	}

	// Stable per-browser correlation id (generated once, then carried by the
	// _bid cookie across all tabs/initiations of this browser).
	browserID := browserIDFromRequest(s.cfg, r)
	if browserID == "" {
		browserID = newRandomID()
		http.SetCookie(w, makeBrowserCookieWithConfig(s.cfg, r, browserID))
	}

	redirectBase := redirectBase(r)
	domain := cookieDomainWithConfig(s.cfg, r)

	// Register the one-time flow server-side before issuing the CSRF state.
	s.reg.CreateFlow(string(pin.Id), browserID, redirectBase, domain)

	// Set the CSRF cookie (format unchanged: pinId:redirect)
	csrf := makeCSRFCookieWithConfig(s.cfg, r, string(pin.Id), redirectBase)
	http.SetCookie(w, csrf)

	if !s.cfg.InsecureCookie && r.Header.Get("X-Forwarded-Proto") != "https" {
		logger.Warn("You are using \"secure\" cookies for a request that was not " +
			"received via https. You should either redirect to https or pass the " +
			"\"insecure-cookie\" config option to permit cookies via http.")
	}

	// Forward them on
	loginURL := s.plex.GetLoginURL(redirectUriWithConfig(s.cfg, r), pin.Code)
	http.Redirect(w, r, loginURL, http.StatusTemporaryRedirect)

	logger.WithFields(logrus.Fields{
		"csrf_cookie": csrf,
		"login_url":   loginURL,
	}).Debug("Set CSRF cookie and redirected to provider login url")
}

func (s *Server) logger(r *http.Request, handler, rule, msg string) *logrus.Entry {
	// Create logger
	logger := log.WithFields(logrus.Fields{
		"handler":   handler,
		"rule":      rule,
		"method":    Sanitize(r.Header.Get("X-Forwarded-Method")),
		"proto":     Sanitize(r.Header.Get("X-Forwarded-Proto")),
		"host":      Sanitize(r.Header.Get("X-Forwarded-Host")),
		"uri":       Sanitize(r.Header.Get("X-Forwarded-Uri")),
		"source_ip": Sanitize(r.Header.Get("X-Forwarded-For")),
	})

	// Log request. Parsing the full cookie jar and attaching it as a field is
	// only useful at debug level; doing it on every request at warn level was
	// pure per-request allocation on the hot authentication path.
	if log.IsLevelEnabled(logrus.DebugLevel) {
		logger.WithFields(logrus.Fields{
			"cookies": r.Cookies(),
		}).Debug(msg)
	} else {
		logger.Debug(msg)
	}

	return logger
}
