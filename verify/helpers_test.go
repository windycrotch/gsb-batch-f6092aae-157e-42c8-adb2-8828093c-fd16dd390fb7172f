package verify

import (
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"testing"
	"time"

	tfaps "github.com/dbendit/traefik-forward-auth-plex-sso/internal"
	"github.com/stretchr/testify/require"
)

// noFollowClient never follows redirects so tests can assert the exact 307 and
// Set-Cookie behaviour of the gateway.
var noFollowClient = &http.Client{
	CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

type env struct {
	t      testing.TB
	mock   *MockPlex
	cfg    *tfaps.Config
	server *tfaps.Server
	ts     *httptest.Server
	host   string
}

func setupEnv(tb testing.TB, mode MockMode, mutate func(*tfaps.Config)) *env {
	tb.Helper()

	mock := NewMockPlex(mode)
	tb.Cleanup(mock.Close)

	cfg, err := tfaps.NewConfig([]string{
		"--secret=acceptance-test-secret-0123456789",
		"--insecure-cookie",
		"--plex-base-url=" + mock.URL(),
	})
	require.NoError(tb, err)
	cfg.Lifetime = 2 * time.Hour
	if mutate != nil {
		mutate(cfg)
	}

	server := tfaps.NewServerWithConfig(cfg)
	tb.Cleanup(server.Close)

	ts := httptest.NewServer(server.Handler())
	tb.Cleanup(ts.Close)

	return &env{
		t:      tb,
		mock:   mock,
		cfg:    cfg,
		server: server,
		ts:     ts,
		host:   ts.Listener.Addr().String(),
	}
}

// fwdRequest builds a request to the test server carrying the Traefik forward
// headers that RootHandler rewrites from.
func (e *env) fwdRequest(method, target string) *http.Request {
	req, err := http.NewRequest(method, e.ts.URL+target, nil)
	require.NoError(e.t, err)
	req.Header.Set("X-Forwarded-Proto", "http")
	req.Header.Set("X-Forwarded-Host", e.host)
	req.Header.Set("X-Forwarded-Method", method)
	return req
}

func cookieNamed(cookies []*http.Cookie, name string) *http.Cookie {
	for _, c := range cookies {
		if c.Name == name && c.Value != "" {
			return c
		}
	}
	return nil
}

func allCookiesNamed(cookies []*http.Cookie, name string) []*http.Cookie {
	var out []*http.Cookie
	for _, c := range cookies {
		if c.Name == name {
			out = append(out, c)
		}
	}
	return out
}

// newJarClient returns an HTTP client with an isolated cookie jar and no
// redirect following.
func newJarClient(tb testing.TB) (*http.Client, http.CookieJar) {
	tb.Helper()
	jar, err := cookiejar.New(nil)
	require.NoError(tb, err)
	return &http.Client{
		Jar: jar,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}, jar
}

// initiateLogin drives an unauthenticated protected request and returns the
// 307 response together with the CSRF cookie issued for that flow.
func (e *env) initiateLogin(client *http.Client, target string) (*http.Response, *http.Cookie) {
	e.t.Helper()
	if client == nil {
		client = noFollowClient
	}
	req := e.fwdRequest(http.MethodGet, target)
	resp, err := client.Do(req)
	require.NoError(e.t, err)
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	require.Equal(e.t, http.StatusTemporaryRedirect, resp.StatusCode, "initiation should redirect to Plex")
	csrf := cookieNamed(resp.Cookies(), e.cfg.CSRFCookieName)
	require.NotNil(e.t, csrf, "initiation must set the CSRF cookie")
	return resp, csrf
}

// callback performs a callback with the given cookies and returns the response
// (body drained but available via StatusCode/Cookies/Header).
func (e *env) callback(csrf *http.Cookie, extra ...*http.Cookie) *http.Response {
	e.t.Helper()
	req := e.fwdRequest(http.MethodGet, e.cfg.Path)
	if csrf != nil {
		req.AddCookie(csrf)
	}
	for _, c := range extra {
		req.AddCookie(c)
	}
	resp, err := noFollowClient.Do(req)
	require.NoError(e.t, err)
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp
}

// authStatus performs an authenticated forward-auth check using exactly the
// supplied cookies and returns the status code.
func (e *env) authStatus(cookies ...*http.Cookie) int {
	e.t.Helper()
	req := e.fwdRequest(http.MethodGet, "/app")
	for _, c := range cookies {
		req.AddCookie(c)
	}
	resp, err := noFollowClient.Do(req)
	require.NoError(e.t, err)
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode
}

// loginFull runs initiation + callback through one jar-backed client and
// returns the winning auth cookie value.
func (e *env) loginFull() *http.Cookie {
	e.t.Helper()
	client, _ := newJarClient(e.t)

	_, csrf := e.initiateLogin(client, "/protected")

	req := e.fwdRequest(http.MethodGet, e.cfg.Path)
	// The jar already holds the CSRF + bid cookies; still add the parsed csrf
	// explicitly so the flow works regardless of jar domain handling.
	req.AddCookie(csrf)
	resp, err := client.Do(req)
	require.NoError(e.t, err)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	require.Equal(e.t, http.StatusTemporaryRedirect, resp.StatusCode,
		"full login should succeed, body=%s", string(body))

	auth := cookieNamed(resp.Cookies(), e.cfg.CookieName)
	require.NotNil(e.t, auth, "successful callback must set the auth cookie")
	return auth
}

func statusText(code int) string { return http.StatusText(code) }
