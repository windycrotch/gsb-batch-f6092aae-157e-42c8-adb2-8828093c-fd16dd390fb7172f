package trauth

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"testing"
	"time"
)

func TestRuleBypassMarkedAndDistinctFromSession(t *testing.T) {
	cfg := CreateConfig()
	cfg.Rules = []Rule{{
		Domain:   "example.test",
		Excludes: []Exclude{{Path: `^/public/.*$`}},
	}}
	env := newTestEnv(t, cfg, false)

	// rule hit: allowed without any cookie, marked as a rule bypass
	resp := env.do(http.MethodGet, "/public/health", nil, "", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("rule bypass expected 200, got %d", resp.StatusCode)
	}
	if got := resp.Header.Get(env.plugin.config.AuthHeader); got != markerRule {
		t.Fatalf("rule marker expected %q, got %q", markerRule, got)
	}

	// same domain, non-matching path with no session stays protected
	resp = env.do(http.MethodGet, "/private", nil, "", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("protected path expected 401, got %d", resp.StatusCode)
	}

	// an authenticated session on a protected path gets the session marker
	jar := login(t, env)
	resp = env.do(http.MethodGet, "/private", jar, "", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("session access expected 200, got %d", resp.StatusCode)
	}
	if got := resp.Header.Get(env.plugin.config.AuthHeader); got != markerSession {
		t.Fatalf("session marker expected %q, got %q", markerSession, got)
	}
}

func TestRuleIPNetBypass(t *testing.T) {
	cfg := CreateConfig()
	cfg.Rules = []Rule{{
		Domain:   "example.test",
		Excludes: []Exclude{{IPNet: "127.0.0.1/32"}},
	}}
	env := newTestEnv(t, cfg, false)

	resp := env.do(http.MethodGet, "/anything", nil, "", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("ipnet rule expected 200, got %d", resp.StatusCode)
	}
	if got := resp.Header.Get(env.plugin.config.AuthHeader); got != markerRule {
		t.Fatalf("rule marker expected %q, got %q", markerRule, got)
	}
}

// mintedSession builds a request carrying a freshly issued session cookie so
// direct-plugin tests reach the downstream handler without going through the
// basic auth challenge.
func mintedSession(t *testing.T, plugin *Trauth, method, target string) *http.Request {
	t.Helper()

	mintRec := httptest.NewRecorder()
	mintReq := httptest.NewRequest(http.MethodGet, "/", nil)
	mintReq.Host = plugin.config.Domain
	if err := issueSession(plugin, plugin.active(), "admin", mintRec, mintReq, plugin.now()); err != nil {
		t.Fatalf("issueSession: %v", err)
	}

	var cookie *http.Cookie
	for _, c := range mintRec.Result().Cookies() {
		if c.Name == plugin.config.CookieName {
			cookie = c
		}
	}
	if cookie == nil {
		t.Fatal("no session cookie minted")
	}

	req := httptest.NewRequest(method, target, nil)
	req.Host = plugin.config.Domain
	req.AddCookie(cookie)
	return req
}

func TestShutdownDrainsInFlightRequests(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	finished := make(chan struct{})

	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		w.WriteHeader(http.StatusOK)
		close(finished)
	})

	cfg := CreateConfig()
	cfg.Domain = "example.test"
	cfg.DrainTimeout = "5s"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	handler, err := New(ctx, next, cfg, "drain")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	plugin := handler.(*Trauth)
	plugin.now = func() time.Time { return time.Now() }

	// send one authenticated request that blocks inside the upstream handler
	rec := httptest.NewRecorder()
	req := mintedSession(t, plugin, http.MethodGet, "/")

	done := make(chan struct{})
	go func() {
		plugin.ServeHTTP(rec, req)
		close(done)
	}()

	<-started

	// begin shutdown while the request is in flight
	shutdownErr := make(chan error, 1)
	go func() { shutdownErr <- plugin.Shutdown(context.Background()) }()

	// wait deterministically until the gate has closed before probing
	select {
	case <-plugin.gate:
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown did not begin draining")
	}

	// a new request during draining must not enter the auth flow
	denied := httptest.NewRecorder()
	plugin.ServeHTTP(denied, httptest.NewRequest(http.MethodGet, "/", nil))
	if denied.Code != http.StatusServiceUnavailable {
		t.Fatalf("draining request expected 503, got %d", denied.Code)
	}
	if denied.Header().Get("Retry-After") == "" {
		t.Fatal("draining response should carry a Retry-After header")
	}

	// let the in-flight request finish; shutdown must return without error
	close(release)
	select {
	case err := <-shutdownErr:
		if err != nil {
			t.Fatalf("graceful drain returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown did not return after in-flight request finished")
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("in-flight request did not complete")
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("in-flight request should complete normally, got %d", rec.Code)
	}
}

func TestShutdownForceFinishesWithinTimeout(t *testing.T) {
	// upstream hangs forever; drain must give up after the configured
	// timeout, return an error and never panic.
	started := make(chan struct{})
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {}
	})

	cfg := CreateConfig()
	cfg.Domain = "example.test"
	cfg.DrainTimeout = "250ms"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	handler, err := New(ctx, next, cfg, "force-drain")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	plugin := handler.(*Trauth)
	plugin.now = func() time.Time { return time.Now() }

	go func() {
		rec := httptest.NewRecorder()
		plugin.ServeHTTP(rec, mintedSession(t, plugin, http.MethodGet, "/"))
	}()
	<-started

	begin := time.Now()
	err = plugin.Shutdown(context.Background())
	elapsed := time.Since(begin)

	if err == nil {
		t.Fatal("expected drain timeout error")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("forced drain took too long: %s", elapsed)
	}

	// Shutdown must remain idempotent and panic-free when called again
	if err := plugin.Shutdown(context.Background()); err == nil {
		t.Fatal("second Shutdown should still report the outstanding in-flight request")
	}
}

func TestPanicInHandlerDoesNotCrash(t *testing.T) {
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("boom")
	})

	cfg := CreateConfig()
	cfg.Domain = "example.test"
	// no htpasswd/CA needed: the session is minted directly below, and the
	// downstream handler panics before any credential check matters.
	cfg.UsersFile = ""
	handler, err := New(context.Background(), next, cfg, "panic")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	plugin := handler.(*Trauth)
	plugin.now = func() time.Time { return time.Now() }
	t.Cleanup(func() { _ = plugin.Shutdown(context.Background()) })

	// a valid session ensures the request reaches the panicking downstream
	// handler rather than being stopped at the auth challenge.
	panicRec := httptest.NewRecorder()
	plugin.ServeHTTP(panicRec, mintedSession(t, plugin, http.MethodGet, "/panic"))

	if panicRec.Code != http.StatusInternalServerError {
		t.Fatalf("panicked request expected 500, got %d", panicRec.Code)
	}

	// the recovered request must have released its in-flight slot
	if err := plugin.Shutdown(context.Background()); err != nil {
		t.Fatalf("waitgroup should be balanced after recovery: %v", err)
	}
}

func TestConcurrentRefreshesNoTornVerdict(t *testing.T) {
	env := newTestEnv(t, nil, false)
	jar := login(t, env)

	const workers = 64
	const iterations = 25

	var wg sync.WaitGroup
	statuses := make(chan int, workers*iterations)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			localJar := newCookieJar()
			// share the same single session cookie across all workers
			name := env.plugin.config.CookieName
			for i := 0; i < iterations; i++ {
				if v, ok := jar.get(name); ok {
					localJar.cookies[name] = v
				}

				resp := env.do(http.MethodGet, "/", localJar, "", "", nil)
				statuses <- resp.StatusCode
				resp.Body.Close()
			}
		}()
	}
	wg.Wait()
	close(statuses)

	all := []int{}
	for s := range statuses {
		all = append(all, s)
	}

	for _, s := range all {
		if s != http.StatusOK {
			t.Fatalf("concurrent valid session must never observe a non-200, got %d", s)
		}
	}
}

func TestConcurrentRequestsMixedLoad(t *testing.T) {
	cfg := CreateConfig()
	cfg.Rules = []Rule{{
		Domain:   "example.test",
		Excludes: []Exclude{{Path: `^/public/.*$`}},
	}}
	env := newTestEnv(t, cfg, false)
	jar := login(t, env)

	var wg sync.WaitGroup
	var mu sync.Mutex
	var failures []string

	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			localJar := newCookieJar()
			name := env.plugin.config.CookieName
			v, _ := jar.get(name)
			localJar.cookies[name] = v

			for j := 0; j < 20; j++ {
				// mostly authenticated, some unauthenticated, some rule paths
				var resp *http.Response
				switch j % 4 {
				case 0:
					resp = env.do(http.MethodGet, "/", localJar, "", "", nil)
				case 1:
					resp = env.do(http.MethodGet, "/", nil, "", "", nil)
				case 2:
					resp = env.do(http.MethodGet, "/public/x", localJar, "", "", nil)
				default:
					resp = env.do(http.MethodGet, "/", localJar, "", "", nil)
				}
				resp.Body.Close()

				switch j % 4 {
				case 1:
					if resp.StatusCode != http.StatusUnauthorized {
						mu.Lock()
						failures = append(failures, fmt.Sprintf("unauth got %d", resp.StatusCode))
						mu.Unlock()
					}
				default:
					if resp.StatusCode != http.StatusOK {
						mu.Lock()
						failures = append(failures, fmt.Sprintf("allowed got %d", resp.StatusCode))
						mu.Unlock()
					}
				}
			}
		}(i)
	}
	wg.Wait()

	sort.Strings(failures)
	if len(failures) > 0 {
		t.Fatalf("mixed load failures: %v", failures)
	}
}
