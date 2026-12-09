package verify

import (
	"testing"
	"time"

	tfaps "github.com/dbendit/traefik-forward-auth-plex-sso/internal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRegistry_LogoutThenFastReloginSameToken models the legacy cookie format's
// second-resolution expiry: a logout followed by an immediate re-login can
// mint the exact same cookie string. The new live session must supersede the
// revocation, and a registry sweep must not drop the shared token index.
func TestRegistry_LogoutThenFastReloginSameToken(t *testing.T) {
	r := tfaps.NewRegistry()
	t.Cleanup(r.Close)

	const cookieValue = "MAC|1799999999|alice@example.com"
	const domain = "127.0.0.1"
	ttl := time.Hour

	// First login commits a session for the domain+user slot.
	f1 := r.CreateFlow("pin-1", "", "http://127.0.0.1", domain)
	_, claimed, _ := r.ClaimFlow("pin-1", "http://127.0.0.1", "", domain)
	require.True(t, claimed)
	s1, err := r.CommitSession(f1, "alice@example.com", cookieValue, domain, "", ttl)
	require.NoError(t, err)
	require.True(t, r.CheckAuthCookie(cookieValue))

	// Logout revokes the exact cookie token.
	r.Logout(tfaps.LogoutRequest{AuthCookieValue: cookieValue, CookieTTL: ttl})
	assert.False(t, r.CheckAuthCookie(cookieValue), "old token denied right after logout")

	// Immediate re-login (new flow, identical deterministic cookie value).
	f2 := r.CreateFlow("pin-2", "", "http://127.0.0.1", domain)
	_, claimed2, _ := r.ClaimFlow("pin-2", "http://127.0.0.1", "", domain)
	require.True(t, claimed2)
	s2, err := r.CommitSession(f2, "alice@example.com", cookieValue, domain, "", ttl)
	require.NoError(t, err)
	require.NotEqual(t, s1.ID, s2.ID)
	assert.True(t, r.CheckAuthCookie(cookieValue), "fresh live session supersedes the revoked identical token")

	// A sweep removes the revoked S1 but must keep the token index pointing at S2.
	r.Sweep()
	assert.True(t, r.CheckAuthCookie(cookieValue), "sweep must not invalidate the reused token index")

	flows, sessions, revoked, slots := r.Counts()
	assert.GreaterOrEqual(t, flows, 2)
	assert.Equal(t, 1, sessions, "only the live session remains after sweep")
	assert.GreaterOrEqual(t, revoked, 1, "revocation tombstone retained")
	assert.Equal(t, 1, slots, "the new session owns the slot")
}

// TestRegistry_BrowserScopedRevocation checks that a logout carrying the
// browser id revokes that browser's session (even without the auth cookie
// value), while other browsers remain unaffected, and that a fresh login for
// the logged-out browser can then complete.
func TestRegistry_BrowserScopedRevocation(t *testing.T) {
	r := tfaps.NewRegistry()
	t.Cleanup(r.Close)
	ttl := time.Hour

	commit := func(pin, bid, email, cookie string) {
		f := r.CreateFlow(pin, bid, "http://x", "example.com")
		_, ok, _ := r.ClaimFlow(pin, "http://x", bid, "example.com")
		require.True(t, ok)
		_, err := r.CommitSession(f, email, cookie, "example.com", bid, ttl)
		require.NoError(t, err)
	}

	commit("p1", "browser-A", "a@example.com", "cookie-a1")
	commit("p3", "browser-B", "b@example.com", "cookie-b1")

	require.True(t, r.CheckAuthCookie("cookie-a1"))
	require.True(t, r.CheckAuthCookie("cookie-b1"))

	// Logout identified by the browser cookie only (no auth cookie presented).
	r.Logout(tfaps.LogoutRequest{BrowserID: "browser-A", CookieTTL: ttl})

	assert.False(t, r.CheckAuthCookie("cookie-a1"), "browser A session revoked")
	assert.True(t, r.CheckAuthCookie("cookie-b1"), "browser B session unaffected")

	// The slot was released: a new login for browser A succeeds.
	commit("p2", "browser-A", "a@example.com", "cookie-a2")
	assert.True(t, r.CheckAuthCookie("cookie-a2"), "re-login after logout works")

	// Normal logout with the auth cookie value revokes the new session too.
	r.Logout(tfaps.LogoutRequest{AuthCookieValue: "cookie-a2", BrowserID: "browser-A", CookieTTL: ttl})
	assert.False(t, r.CheckAuthCookie("cookie-a2"))
	assert.True(t, r.CheckAuthCookie("cookie-b1"))
}
