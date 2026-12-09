package trauth

import (
	"net/http"
	"testing"
	"time"
)

// login performs basic auth and stores the resulting session cookie.
func login(t *testing.T, env *testEnv) *cookieJar {
	t.Helper()

	jar := newCookieJar()
	resp := env.do(http.MethodGet, "/", jar, "admin", "password", nil)
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusFound {
		t.Fatalf("login: expected 302 redirect, got %d", resp.StatusCode)
	}
	if got := resp.Header.Get(env.plugin.config.AuthHeader); got != markerBasic {
		t.Fatalf("login marker: expected %q, got %q", markerBasic, got)
	}
	if _, ok := jar.get(env.plugin.config.CookieName); !ok {
		t.Fatal("login: session cookie was not set")
	}

	return jar
}

func TestBasicAuthChallengeAndLogin(t *testing.T) {
	env := newTestEnv(t, nil, false)

	// no credentials -> 401 with the basic challenge, no marker
	resp := env.do(http.MethodGet, "/", nil, "", "", nil)
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", resp.StatusCode)
	}
	if resp.Header.Get("Www-Authenticate") == "" {
		t.Fatal("expected a WWW-Authenticate challenge")
	}
	if resp.Header.Get(env.plugin.config.AuthHeader) != "" {
		t.Fatal("unauthenticated request must not carry an auth marker")
	}

	// wrong password -> still 401
	bad := newCookieJar()
	resp = env.do(http.MethodGet, "/", bad, "admin", "wrong", nil)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for bad password, got %d", resp.StatusCode)
	}
}

func TestSessionAllowsAccessAndMarks(t *testing.T) {
	env := newTestEnv(t, nil, false)
	jar := login(t, env)

	resp := env.do(http.MethodGet, "/", jar, "", "", nil)
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 with session, got %d", resp.StatusCode)
	}
	if got := resp.Header.Get(env.plugin.config.AuthHeader); got != markerSession {
		t.Fatalf("expected session marker %q, got %q", markerSession, got)
	}
}

func TestIdleTimeout(t *testing.T) {
	cfg := CreateConfig()
	cfg.IdleTimeout = "2m"
	cfg.AbsoluteTimeout = "24h"
	env := newTestEnv(t, cfg, false)
	jar := login(t, env)

	// access inside the idle window refreshes it
	env.clock.advance(90 * time.Second)
	resp := env.do(http.MethodGet, "/", jar, "", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("active session expected 200, got %d", resp.StatusCode)
	}

	// another 90s: still inside the *refreshed* window (would have expired
	// against the original issuance window), proving the slide works
	env.clock.advance(90 * time.Second)
	resp = env.do(http.MethodGet, "/", jar, "", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("slid session expected 200, got %d", resp.StatusCode)
	}

	// now go quiet for longer than the idle timeout
	env.clock.advance(3 * time.Minute)
	resp = env.do(http.MethodGet, "/", jar, "", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("idle-expired session expected 401, got %d", resp.StatusCode)
	}
	if resp.Header.Get("Www-Authenticate") == "" {
		t.Fatal("idle expiry must re-issue an authentication challenge")
	}

	// the stale cookie must have been cleared
	if _, ok := jar.get(env.plugin.config.CookieName); ok {
		t.Fatal("idle expiry must clear the session cookie")
	}

	// re-authenticating with fresh credentials establishes a new session
	jar2 := login(t, env)
	resp = env.do(http.MethodGet, "/", jar2, "", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("new session expected 200, got %d", resp.StatusCode)
	}
}

func TestAbsoluteTimeoutNotExtended(t *testing.T) {
	cfg := CreateConfig()
	cfg.IdleTimeout = "10m"
	cfg.AbsoluteTimeout = "1h"
	env := newTestEnv(t, cfg, false)
	jar := login(t, env)

	// stay continuously active, well within every idle window
	for i := 0; i < 6; i++ {
		env.clock.advance(9 * time.Minute)
		resp := env.do(http.MethodGet, "/", jar, "", "", nil)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("step %d: active session expected 200, got %d", i, resp.StatusCode)
		}
	}

	// 54 minutes elapsed; cross the 1 hour absolute deadline next
	env.clock.advance(10 * time.Minute)
	resp := env.do(http.MethodGet, "/", jar, "", "", nil)
	resp.Body.Close()

	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("absolute expiry expected 401 despite activity, got %d", resp.StatusCode)
	}
	if _, ok := jar.get(env.plugin.config.CookieName); ok {
		t.Fatal("absolute expiry must clear the session cookie")
	}

	// and re-auth must be required rather than silently reusing identity
	resp = env.do(http.MethodGet, "/", jar, "", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized || resp.Header.Get("Www-Authenticate") == "" {
		t.Fatal("absolute expiry must force a fresh challenge")
	}
}

func TestRefreshDoesNotExtendAbsoluteDeadline(t *testing.T) {
	cfg := CreateConfig()
	cfg.IdleTimeout = "10m"
	cfg.AbsoluteTimeout = "30m"
	env := newTestEnv(t, cfg, false)
	jar := login(t, env)

	// stay active so the idle window never trips, approaching but not
	// crossing the 30 minute absolute deadline.
	env.clock.advance(9 * time.Minute)
	resp := env.do(http.MethodGet, "/", jar, "", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 at 9m, got %d", resp.StatusCode)
	}

	env.clock.advance(9 * time.Minute)
	resp = env.do(http.MethodGet, "/", jar, "", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 at 18m, got %d", resp.StatusCode)
	}

	// at 27m (idle still valid); inspect the rewritten cookie Max-Age: it
	// must shrink to the remaining absolute lifetime (~3 minutes), proving
	// the refresh does not push the absolute deadline out.
	env.clock.advance(9 * time.Minute)
	resp = env.do(http.MethodGet, "/", jar, "", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 at 27m, got %d", resp.StatusCode)
	}

	var maxAge int
	for _, c := range resp.Cookies() {
		if c.Name == env.plugin.config.CookieName {
			maxAge = c.MaxAge
		}
	}
	if maxAge != 180 {
		t.Fatalf("refreshed cookie Max-Age should be 180s remaining, got %d", maxAge)
	}
}

func TestIdleDisabledAbsoluteStillApplies(t *testing.T) {
	cfg := CreateConfig()
	cfg.IdleTimeout = "0"
	cfg.AbsoluteTimeout = "1h"
	env := newTestEnv(t, cfg, false)
	jar := login(t, env)

	env.clock.advance(2 * time.Hour)
	resp := env.do(http.MethodGet, "/", jar, "", "", nil)
	resp.Body.Close()

	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("absolute limit must still apply with idle disabled, got %d", resp.StatusCode)
	}
}

func TestTamperedCookieRejectedAndCleared(t *testing.T) {
	env := newTestEnv(t, nil, false)
	jar := login(t, env)

	// corrupt the signed cookie value
	name := env.plugin.config.CookieName
	jar.cookies[name] = jar.cookies[name] + "tamper"

	resp := env.do(http.MethodGet, "/", jar, "", "", nil)
	resp.Body.Close()

	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("tampered cookie expected 401, got %d", resp.StatusCode)
	}
	if _, ok := jar.get(name); ok {
		t.Fatal("tampered cookie must be cleared")
	}
}

func TestValidateSessionPure(t *testing.T) {
	cfg := CreateConfig()
	cfg.IdleTimeout = "10m"
	cfg.AbsoluteTimeout = "1h"
	env := newTestEnv(t, cfg, false)

	base := env.clock.now()
	state := env.plugin.active()

	user := User{
		Username:      "admin",
		IssuedAt:      base.Unix(),
		LastSeen:      base.Unix(),
		Epoch:         state.epoch,
		Authenticated: true,
	}

	if d := validateSession(user, state, base.Add(9*time.Minute), cfg); d != sessionValid {
		t.Fatalf("expected valid, got %s", d)
	}
	if d := validateSession(user, state, base.Add(11*time.Minute), cfg); d != sessionIdleExpired {
		t.Fatalf("expected idle expiry, got %s", d)
	}
	if d := validateSession(user, state, base.Add(61*time.Minute), cfg); d != sessionAbsoluteExpired {
		t.Fatalf("expected absolute expiry, got %s", d)
	}

	user.Epoch = state.epoch + 1
	if d := validateSession(user, state, base.Add(time.Minute), cfg); d != sessionEpochExpired {
		t.Fatalf("expected epoch expiry, got %s", d)
	}
}
