package verify

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	tfaps "github.com/dbendit/traefik-forward-auth-plex-sso/internal"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	// Keep expected warn/error logs from the handlers out of test output.
	logrus.SetLevel(logrus.ErrorLevel)
	os.Exit(m.Run())
}

// rawCallback fires one callback request without testify assertions, making it
// safe to call from worker goroutines.
func (e *env) rawCallback(csrf *http.Cookie, extra ...*http.Cookie) (*http.Response, error) {
	req := e.fwdRequest(http.MethodGet, e.cfg.Path)
	if csrf != nil {
		req.AddCookie(csrf)
	}
	for _, c := range extra {
		req.AddCookie(c)
	}
	resp, err := noFollowClient.Do(req)
	if err != nil {
		return nil, err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp, nil
}

type cbResult struct {
	status     int
	authCookie *http.Cookie
	location   string
}

// fireConcurrentCallbacks releases n callback goroutines at a barrier and
// collects each result.
func fireConcurrentCallbacks(e *env, n int, build func(i int) (*http.Cookie, []*http.Cookie)) []cbResult {
	results := make([]cbResult, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			<-start
			csrf, extra := build(i)
			resp, err := e.rawCallback(csrf, extra...)
			if err != nil {
				results[i] = cbResult{status: -1}
				return
			}
			r := cbResult{status: resp.StatusCode, location: resp.Header.Get("Location")}
			if ac := cookieNamed(resp.Cookies(), e.cfg.CookieName); ac != nil {
				r.authCookie = ac
			}
			results[i] = r
		}(i)
	}
	close(start)
	wg.Wait()
	return results
}

func countStatus(results []cbResult, code int) int {
	n := 0
	for _, r := range results {
		if r.status == code {
			n++
		}
	}
	return n
}

func countAuthCookies(results []cbResult) int {
	n := 0
	for _, r := range results {
		if r.authCookie != nil {
			n++
		}
	}
	return n
}

// A1/A7 style 1: many concurrent callbacks presenting the SAME CSRF/flow
// (the cookie-jar overwrite/duplicate case). Exactly one callback wins the
// one-time flow claim and issues a session; every other callback is explicitly
// rejected with 409.
func TestAcceptanceA1_SameFlowConcurrentCallbacks(t *testing.T) {
	e := setupEnv(t, MockOK, nil)

	client, _ := newJarClient(t)
	_, csrf := e.initiateLogin(client, "/protected")

	const n = 64
	results := fireConcurrentCallbacks(e, n, func(int) (*http.Cookie, []*http.Cookie) {
		return csrf, nil
	})

	assert.Equal(t, 1, countStatus(results, http.StatusTemporaryRedirect),
		"exactly one callback must succeed for one flow")
	assert.Equal(t, n-1, countStatus(results, http.StatusConflict),
		"all duplicate callbacks must be explicitly rejected (409)")
	assert.Equal(t, 1, countAuthCookies(results), "exactly one auth cookie may be issued")

	var winner *http.Cookie
	for _, r := range results {
		if r.status == http.StatusTemporaryRedirect {
			winner = r.authCookie
			assert.Equal(t, "http://"+e.host, r.location, "winner redirects to stored target")
		}
	}
	require.NotNil(t, winner)
	assert.Equal(t, http.StatusOK, e.authStatus(winner),
		"the winning session must authenticate on the auth endpoint")

	flows, sessions, revoked, slots := e.server.Registry().Counts()
	assert.GreaterOrEqual(t, flows, 1)
	assert.Equal(t, 1, sessions, "exactly one session registered")
	assert.Equal(t, 1, slots, "exactly one browser/domain slot occupied")
	_ = revoked
}

// A1/A7 style 2: N distinct login flows (one per tab) sharing the same browser
// correlation id. The first successful commit owns the browser slot; the rest
// are rejected at commit time and never overwrite the session.
func TestAcceptanceA1_DistinctFlowsSharedBrowser(t *testing.T) {
	e := setupEnv(t, MockOK, nil)

	const n = 32
	jarClient, _ := newJarClient(t)

	type flow struct {
		csrf *http.Cookie
		bid  *http.Cookie
	}
	flows := make([]flow, 0, n)
	var bid *http.Cookie
	for i := 0; i < n; i++ {
		resp, csrf := e.initiateLogin(jarClient, "/protected")
		if bid == nil {
			bid = cookieNamed(resp.Cookies(), e.cfg.CookieName+"_bid")
		}
		require.NotNil(t, bid, "first initiation must set the browser id cookie")
		flows = append(flows, flow{csrf: csrf, bid: bid})
	}

	results := fireConcurrentCallbacks(e, n, func(i int) (*http.Cookie, []*http.Cookie) {
		return flows[i].csrf, []*http.Cookie{flows[i].bid}
	})

	assert.Equal(t, 1, countStatus(results, http.StatusTemporaryRedirect), "one session wins")
	assert.Equal(t, n-1, countStatus(results, http.StatusConflict), "losers get explicit 409")
	assert.Equal(t, 1, countAuthCookies(results), "only the winner sets an auth cookie")

	var winner *http.Cookie
	for _, r := range results {
		if r.authCookie != nil {
			winner = r.authCookie
		}
	}
	require.NotNil(t, winner)
	assert.Equal(t, http.StatusOK, e.authStatus(winner), "first-completed session stays valid")
}

// A1 style 3: distinct flows with no browser cookie (raw concurrent clients,
// e.g. a verifier driving callbacks directly). The domain-scoped slot still
// guarantees a single survivor.
func TestAcceptanceA1_DistinctFlowsNoBrowserCookie(t *testing.T) {
	e := setupEnv(t, MockOK, nil)

	const n = 32
	flows := make([]*http.Cookie, 0, n)
	for i := 0; i < n; i++ {
		// Fresh client per initiation => no shared bid cookie is sent; we only
		// keep the per-flow CSRF cookie.
		_, csrf := e.initiateLogin(nil, "/protected")
		flows = append(flows, csrf)
	}

	results := fireConcurrentCallbacks(e, n, func(i int) (*http.Cookie, []*http.Cookie) {
		return flows[i], nil
	})

	assert.Equal(t, 1, countStatus(results, http.StatusTemporaryRedirect))
	assert.Equal(t, n-1, countStatus(results, http.StatusConflict))
	assert.Equal(t, 1, countAuthCookies(results))

	var winner *http.Cookie
	for _, r := range results {
		if r.authCookie != nil {
			winner = r.authCookie
		}
	}
	require.NotNil(t, winner)
	assert.Equal(t, http.StatusOK, e.authStatus(winner))
}

// A2: logout revokes the previously issued session; the saved old cookie value
// (and the full old cookie set) can no longer pass authentication. A fresh
// login afterwards completes normally.
func TestAcceptanceA2_LogoutRevokesOldCookie(t *testing.T) {
	e := setupEnv(t, MockOK, func(cfg *tfaps.Config) {
		cfg.ServerIdentifier = "srv-1"
	})

	client, jar := newJarClient(t)
	_, csrf := e.initiateLogin(client, "/protected")

	// Complete the callback through the jar client (carries csrf + bid).
	req := e.fwdRequest(http.MethodGet, e.cfg.Path)
	req.AddCookie(csrf)
	cbResp, err := client.Do(req)
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, cbResp.Body)
	_ = cbResp.Body.Close()
	require.Equal(t, http.StatusTemporaryRedirect, cbResp.StatusCode)

	oldAuth := cookieNamed(cbResp.Cookies(), e.cfg.CookieName)
	require.NotNil(t, oldAuth)
	oldBid := cookieNamed(cbResp.Cookies(), e.cfg.CookieName+"_bid")

	// Old cookie works before logout.
	require.Equal(t, http.StatusOK, e.authStatus(oldAuth), "session valid before logout")

	// Logout through the same browser jar.
	logoutReq := e.fwdRequest(http.MethodGet, e.cfg.Path+"/logout")
	logoutResp, err := client.Do(logoutReq)
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, logoutResp.Body)
	_ = logoutResp.Body.Close()
	assert.Equal(t, http.StatusUnauthorized, logoutResp.StatusCode,
		"logout with no logout-redirect returns 401 body as before")

	// A2 core: replay the saved old auth cookie value alone.
	assert.Equal(t, http.StatusUnauthorized, e.authStatus(oldAuth),
		"saved old cookie value must be rejected after logout")

	// Replay the complete pre-logout cookie set (auth + browser id).
	extra := []*http.Cookie{}
	if oldBid != nil {
		extra = append(extra, oldBid)
	}
	assert.Equal(t, http.StatusUnauthorized, e.authStatus(append([]*http.Cookie{oldAuth}, extra...)...),
		"full old cookie set must also be rejected")

	// The jar itself should no longer hold a usable auth cookie.
	tsURL, parseErr := url.Parse(e.ts.URL)
	require.NoError(t, parseErr)
	jarCookies := jar.Cookies(tsURL)
	for _, c := range jarCookies {
		if c.Name == e.cfg.CookieName {
			assert.Empty(t, c.Value, "logout must clear the auth cookie in the jar")
		}
	}

	// A3-adjacent: after logout a brand-new login completes successfully.
	newAuth := e.loginFull()
	assert.Equal(t, http.StatusOK, e.authStatus(newAuth), "re-login after logout must succeed")
}

// A3/A8: every callback failure mode must leave no usable login state, and a
// subsequent login (new flow, and retry of the same flow after recovery) must
// complete.
func TestAcceptanceA3_FailurePathsLeaveNoSessionAndReloginWorks(t *testing.T) {
	cases := []struct {
		name       string
		mode       MockMode
		mutate     func(*tfaps.Config)
		wantStatus int
	}{
		{"token exchange failure", MockTokenFail, nil, http.StatusServiceUnavailable},
		{"empty token (pin not approved)", MockTokenEmpty, nil, http.StatusServiceUnavailable},
		{"user query failure", MockUserFail, nil, http.StatusServiceUnavailable},
		{"access tier query failure", MockAccessFail, func(c *tfaps.Config) { c.ServerIdentifier = "srv-1" }, http.StatusServiceUnavailable},
		{"no server membership", MockNoAccess, func(c *tfaps.Config) { c.ServerIdentifier = "srv-1" }, http.StatusForbidden},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := setupEnv(t, tc.mode, tc.mutate)

			_, csrf := e.initiateLogin(nil, "/protected")

			// Failed callback.
			resp := e.callback(csrf)
			assert.Equal(t, tc.wantStatus, resp.StatusCode)
			assert.Nil(t, cookieNamed(resp.Cookies(), e.cfg.CookieName),
				"failed callback must not set an auth cookie")

			// No session may exist server-side.
			_, sessions, revoked, _ := e.server.Registry().Counts()
			assert.Equal(t, 0, sessions, "no session record after failed callback")
			_ = revoked

			// The failed flow is not poisoned: after the provider recovers,
			// retrying the SAME callback flow succeeds (claim allows Failed).
			e.mock.SetMode(MockOK)
			retry := e.callback(csrf)
			assert.Equal(t, http.StatusTemporaryRedirect, retry.StatusCode,
				"retry of the recovered flow should complete")
			retryAuth := cookieNamed(retry.Cookies(), e.cfg.CookieName)
			require.NotNil(t, retryAuth, "retry must issue an auth cookie")
			assert.Equal(t, http.StatusOK, e.authStatus(retryAuth))

			// And a fresh login initiation also works end to end.
			freshAuth := e.loginFull()
			assert.Equal(t, http.StatusOK, e.authStatus(freshAuth))
		})
	}
}

// A6: on shutdown the server stops accepting new connections, cancels
// in-flight provider work so a slow callback fails without committing a
// session, and the drain completes well inside the 5s budget.
func TestAcceptanceA6_ShutdownDrainsWithoutHalfSession(t *testing.T) {
	e := setupEnv(t, MockSlowToken, nil)
	e.mock.SetDelay(2 * time.Second)

	_, csrf := e.initiateLogin(nil, "/protected")

	// Real http.Server wired exactly like cmd/main.go (lifecycle base context).
	httpSrv := &http.Server{Handler: e.server.Handler()}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	httpSrv.BaseContext = func(net.Listener) context.Context { return e.server.Context() }
	go func() { _ = httpSrv.Serve(listener) }()

	// Re-point the environment host at the lifecycle server? The callback
	// helper uses e.ts; instead drive the lifecycle server directly here.
	lifeURL := "http://" + listener.Addr().String()
	req := func(path string) *http.Request {
		r, err := http.NewRequest(http.MethodGet, lifeURL+path, nil)
		require.NoError(t, err)
		r.Header.Set("X-Forwarded-Proto", "http")
		r.Header.Set("X-Forwarded-Host", listener.Addr().String())
		r.Header.Set("X-Forwarded-Method", "GET")
		return r
	}

	cbErr := make(chan cbResult, 1)
	go func() {
		r := req(e.cfg.Path)
		r.AddCookie(csrf)
		resp, err := noFollowClient.Do(r)
		if err != nil {
			cbErr <- cbResult{status: -1}
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		cbErr <- cbResult{status: resp.StatusCode, authCookie: cookieNamed(resp.Cookies(), e.cfg.CookieName)}
	}()

	// Wait until the slow Plex token call is actually in flight.
	select {
	case <-e.mock.SlowStarted():
	case <-time.After(2 * time.Second):
		t.Fatal("mock token request did not start")
	}
	// Give the callback a moment to be blocked inside the provider call.
	time.Sleep(100 * time.Millisecond)

	start := time.Now()
	e.server.BeginShutdown() // cancel lifecycle context -> abort Plex call
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, httpSrv.Shutdown(shutdownCtx))
	elapsed := time.Since(start)
	assert.Less(t, elapsed, 5*time.Second, "shutdown must finish within the 5s boundary")

	select {
	case res := <-cbErr:
		assert.Equal(t, http.StatusServiceUnavailable, res.status,
			"in-flight callback aborted by shutdown must fail cleanly")
		assert.Nil(t, res.authCookie, "no auth cookie may be issued by an interrupted callback")
	case <-time.After(2 * time.Second):
		t.Fatal("callback did not return after shutdown")
	}

	// Listener closed: new requests are refused.
	_, err = noFollowClient.Get(lifeURL + "/app")
	assert.Error(t, err, "server must stop accepting new requests after shutdown")

	_, sessions, _, _ := e.server.Registry().Counts()
	assert.Equal(t, 0, sessions, "shutdown must not leave a committed/half session")

	e.server.Close()
}

// TestAcceptanceA4_200ConcurrentLatency is the P95/P99 budget probe. It only
// runs when FAPS_PERF=1 so ordinary test runs stay quick. Run without -race:
//
//	FAPS_PERF=1 go test ./verify/ -run TestAcceptanceA4 -v -count=1
func TestAcceptanceA4_200ConcurrentLatency(t *testing.T) {
	if os.Getenv("FAPS_PERF") == "" {
		t.Skip("set FAPS_PERF=1 to run the 200-callback latency probe")
	}
	e := setupEnv(t, MockOK, nil)

	const n = 200
	flows := make([]*http.Cookie, n)
	for i := 0; i < n; i++ {
		_, csrf := e.initiateLogin(nil, "/protected")
		flows[i] = csrf
	}

	// Callback latency under 200-way concurrency.
	cbLat := make([]time.Duration, n)
	var wg sync.WaitGroup
	startBarrier := make(chan struct{})
	wg.Add(n)
	t0 := time.Now()
	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			<-startBarrier
			s := time.Now()
			resp, err := e.rawCallback(flows[i])
			cbLat[i] = time.Since(s)
			if err == nil {
				_ = resp.Body.Close()
			}
		}(i)
	}
	close(startBarrier)
	wg.Wait()
	totalCB := time.Since(t0)
	p95cb, p99cb := percentiles(cbLat)
	t.Logf("CALLBACK n=%d total=%v P50=%v P95=%v P99=%v", n, totalCB, percentile(cbLat, 0.50), p95cb, p99cb)
	assert.LessOrEqual(t, p95cb, 200*time.Millisecond, "callback P95 <= 200ms")
	assert.LessOrEqual(t, p99cb, 500*time.Millisecond, "callback P99 <= 500ms")

	// Auth endpoint latency with a valid session, 200 concurrent.
	auth := e.loginFull()
	authLat := make([]time.Duration, n)
	wg.Add(n)
	startBarrier2 := make(chan struct{})
	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			<-startBarrier2
			s := time.Now()
			code := e.authStatus(auth)
			authLat[i] = time.Since(s)
			assert.Equal(t, http.StatusOK, code)
		}(i)
	}
	close(startBarrier2)
	wg.Wait()
	p95a, p99a := percentiles(authLat)
	t.Logf("AUTH n=%d P50=%v P95=%v P99=%v", n, percentile(authLat, 0.50), p95a, p99a)
	assert.LessOrEqual(t, p95a, 200*time.Millisecond, "auth P95 <= 200ms")
	assert.LessOrEqual(t, p99a, 500*time.Millisecond, "auth P99 <= 500ms")
}

// TestSoakA5 is the 5-minute/50rps memory-and-correctness soak. It is gated
// behind FAPS_SOAK=1; duration seconds override via FAPS_SOAK_SECONDS.
//
//	FAPS_SOAK=1 FAPS_SOAK_SECONDS=60 go test ./verify/ -run TestSoakA5 -v -count=1
func TestSoakA5(t *testing.T) {
	if os.Getenv("FAPS_SOAK") == "" {
		t.Skip("set FAPS_SOAK=1 to run the sustained auth soak")
	}
	seconds := 300
	if v := os.Getenv("FAPS_SOAK_SECONDS"); v != "" {
		if d, err := time.ParseDuration(v + "s"); err == nil {
			seconds = int(d.Seconds())
		} else if n, err := fmt.Sscanf(v, "%d", &seconds); n != 1 || err != nil {
			t.Fatalf("bad FAPS_SOAK_SECONDS %q", v)
		}
	}

	e := setupEnv(t, MockOK, nil)
	auth := e.loginFull()

	// Warm up + force GC so the baseline reflects steady state.
	for i := 0; i < 200; i++ {
		if code := e.authStatus(auth); code != http.StatusOK {
			t.Fatalf("warmup auth failed: %d", code)
		}
	}
	runtimeGC()
	var ms0 memStats
	readMemStats(&ms0)

	var okCount, badCount, wrongAllow atomic.Int64
	deadline := time.Now().Add(time.Duration(seconds) * time.Second)
	ticker := time.NewTicker(20 * time.Millisecond) // 50 requests/s
	defer ticker.Stop()

	// Worker pool consumes rate-limited jobs.
	jobs := make(chan struct{}, 256)
	var wg sync.WaitGroup
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range jobs {
				code := e.authStatus(auth)
				if code == http.StatusOK {
					okCount.Add(1)
				} else {
					badCount.Add(1)
				}
				// Periodically replay a forged/revoked token; it must never pass.
				if okCount.Load()%25 == 0 {
					bogus := &http.Cookie{Name: e.cfg.CookieName, Value: "bogus|1|x"}
					if e.authStatus(bogus) == http.StatusOK {
						wrongAllow.Add(1)
					}
				}
			}
		}()
	}

	for time.Now().Before(deadline) {
		select {
		case <-ticker.C:
			jobs <- struct{}{}
		case <-time.After(time.Until(deadline)):
		}
	}
	close(jobs)
	wg.Wait()

	runtimeGC()
	time.Sleep(200 * time.Millisecond)
	runtimeGC()
	var ms1 memStats
	readMemStats(&ms1)

	t.Logf("SOAK seconds=%d validAuthOK=%d unexpectedNon200=%d wrongAllows=%d",
		seconds, okCount.Load(), badCount.Load(), wrongAllow.Load())
	t.Logf("MEM HeapAlloc %d -> %d (delta %d bytes); Sys %d -> %d (delta %d bytes)",
		ms0.heapAlloc, ms1.heapAlloc, int64(ms1.heapAlloc)-int64(ms0.heapAlloc),
		ms0.sys, ms1.sys, int64(ms1.sys)-int64(ms0.sys))

	assert.Equal(t, int64(0), badCount.Load(), "every valid-cookie auth request must be allowed")
	assert.Equal(t, int64(0), wrongAllow.Load(), "forged cookies must never be allowed")

	heapGrowth := int64(ms1.heapAlloc) - int64(ms0.heapAlloc)
	sysGrowth := int64(ms1.sys) - int64(ms0.sys)
	// The acceptance budget is 64MB of resident growth; HeapAlloc after GC is
	// the tightest measure and Sys covers runtime reserved growth.
	if heapGrowth > 64<<20 {
		t.Errorf("HeapAlloc growth %d bytes exceeds 64MB", heapGrowth)
	}
	if sysGrowth > 64<<20 {
		t.Errorf("Sys growth %d bytes exceeds 64MB", sysGrowth)
	}
}
