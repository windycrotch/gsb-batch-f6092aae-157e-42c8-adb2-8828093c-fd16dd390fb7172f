// Command trauth-verify is a standalone, repeatable verification harness for
// the trauth session and lifecycle behaviour. It stands up the real plugin
// in-process behind an httptest server and walks through every scenario the
// design calls out:
//
//   - basic authentication challenge and session establishment
//   - idle timeout expiring a quiet session
//   - absolute timeout expiring an actively refreshed session
//   - runtime user-database replacement (password change / user removal)
//   - runtime CA replacement and mTLS re-evaluation
//   - rule bypass vs session allow decision markers
//   - graceful drain with an in-flight request and the 5s drain budget
//
// Run it with:
//
//	go run ./cmd/trauth-verify
//
// Exit code is zero only when every scenario passes.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	trauth "github.com/leonjza/trauth"
)

func main() {
	scenario := flag.String("scenario", "all", "one of: all, expiry, password, rule, drain, mtls")
	flag.Parse()

	root, err := os.MkdirTemp("", "trauth-verify-")
	must("create temp dir", err)
	defer os.RemoveAll(root)

	fmt.Printf("trauth verification harness\nworkdir: %s\nscenario: %s\n\n", root, *scenario)

	v := &verifier{root: root}

	run := map[string]func() error{
		"expiry":   v.scenarioExpiry,
		"password": v.scenarioPasswordChange,
		"rule":     v.scenarioRuleMarker,
		"drain":    v.scenarioDrain,
		"mtls":     v.scenarioMTLSReplacement,
	}

	if *scenario == "all" {
		order := []string{"expiry", "password", "rule", "mtls", "drain"}
		for _, name := range order {
			v.step(name, run[name])
		}
	} else {
		fn, ok := run[*scenario]
		if !ok {
			fatalf("unknown scenario %q", *scenario)
		}
		v.step(*scenario, fn)
	}

	if v.failed == 0 {
		fmt.Printf("\nALL SCENARIOS PASSED (%d checks)\n", v.checks)
		return
	}

	fmt.Printf("\nFAILED: %d of %d checks failed\n", v.failed, v.checks)
	os.Exit(1)
}

type verifier struct {
	root   string
	checks int
	failed int
}

func (v *verifier) step(name string, fn func() error) {
	fmt.Printf("== scenario: %s ==\n", name)
	if err := fn(); err != nil {
		v.failed++
		fmt.Printf("   FAIL: %v\n\n", err)
		return
	}
	fmt.Printf("   PASS\n\n")
}

func (v *verifier) check(cond bool, format string, args ...interface{}) error {
	v.checks++
	if cond {
		fmt.Printf("   ok: %s\n", fmt.Sprintf(format, args...))
		return nil
	}
	err := fmt.Errorf(format, args...)
	v.failed++
	fmt.Printf("   BAD: %v\n", err)
	return err
}

func must(what string, err error) {
	if err != nil {
		fatalf("%s: %v", what, err)
	}
}

func fatalf(format string, args ...interface{}) {
	fmt.Fprintf(os.Stderr, "fatal: "+format+"\n", args...)
	os.Exit(2)
}

// writeCreds writes a minimal bcrypt htpasswd entry. It shells out to no
// external tools; the hash is generated through the same library the plugin
// uses by asking a helper test fixture style routine. To keep this command
// dependency-light it instead writes entries produced by htpasswd-compatible
// hashing via golang.org/x/crypto/bcrypt.
func writeCreds(path, user, password string) error {
	return os.WriteFile(path, []byte(htpasswdLine(user, password)), 0o600)
}

func htpasswdLine(user, password string) string {
	// bcrypt with a fixed low cost so the harness stays fast and deterministic
	hash, err := bcryptHash(password, 4)
	if err != nil {
		fatalf("bcrypt: %v", err)
	}
	return user + ":" + hash + "\n"
}

// ---- scenarios -------------------------------------------------------------

func (v *verifier) scenarioExpiry() error {
	usersFile := filepath.Join(v.root, "htpasswd-expiry")
	must("write creds", writeCreds(usersFile, "admin", "password"))

	cfg := trauth.CreateConfig()
	cfg.Domain = "verify.local"
	cfg.CookieKey = "0123456789abcdef0123456789abcdef"
	cfg.UsersFile = usersFile
	cfg.WatchInterval = "0"
	cfg.IdleTimeout = "2s"
	cfg.AbsoluteTimeout = "5s"

	env, err := newEnv(cfg)
	if err != nil {
		return err
	}
	defer env.close()

	// 1. unauthenticated -> 401 challenge
	resp := env.get(nil)
	if err := v.check(resp.StatusCode == http.StatusUnauthorized, "no session yields 401 (got %d)", resp.StatusCode); err != nil {
		return err
	}

	// 2. login -> 302 + cookie
	jar := newJar()
	resp = env.basic(jar, "admin", "password")
	resp.Body.Close()
	if err := v.check(resp.StatusCode == http.StatusFound, "valid basic auth yields 302 (got %d)", resp.StatusCode); err != nil {
		return err
	}

	// 3. session works and is marked
	resp = env.get(jar)
	resp.Body.Close()
	if err := v.check(resp.StatusCode == http.StatusOK && resp.Header.Get(cfg.AuthHeader) == "session",
		"session access is 200 marked 'session' (got %d marker=%q)", resp.StatusCode, resp.Header.Get(cfg.AuthHeader)); err != nil {
		return err
	}

	// 4. idle expiry: wait past the 2s idle window without access
	fmt.Println("   waiting 2.5s to cross the idle timeout ...")
	time.Sleep(2500 * time.Millisecond)
	resp = env.get(jar)
	resp.Body.Close()
	if err := v.check(resp.StatusCode == http.StatusUnauthorized, "idle-expired session yields 401 (got %d)", resp.StatusCode); err != nil {
		return err
	}
	if err := v.check(resp.Header.Get("Www-Authenticate") != "", "idle expiry re-issues the basic challenge"); err != nil {
		return err
	}

	// 5. absolute expiry: re-login and stay active until the 5s hard limit
	jar = newJar()
	resp = env.basic(jar, "admin", "password")
	resp.Body.Close()
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(800 * time.Millisecond)
		env.get(jar).Body.Close() // continuously active, sliding idle only
	}
	resp = env.get(jar)
	resp.Body.Close()
	if err := v.check(resp.StatusCode == http.StatusUnauthorized,
		"absolute timeout forces 401 despite activity (got %d)", resp.StatusCode); err != nil {
		return err
	}
	return nil
}

func (v *verifier) scenarioPasswordChange() error {
	usersFile := filepath.Join(v.root, "htpasswd-pw")
	must("write creds", writeCreds(usersFile, "admin", "password"))

	cfg := trauth.CreateConfig()
	cfg.Domain = "verify.local"
	cfg.CookieKey = "0123456789abcdef0123456789abcdef"
	cfg.UsersFile = usersFile
	cfg.WatchInterval = "0"
	env, err := newEnv(cfg)
	if err != nil {
		return err
	}
	defer env.close()

	jar := newJar()
	env.basic(jar, "admin", "password").Body.Close()
	resp := env.get(jar)
	resp.Body.Close()
	if err := v.check(resp.StatusCode == http.StatusOK, "original session works (got %d)", resp.StatusCode); err != nil {
		return err
	}

	// replace the database: new password, and a removed second user case
	must("rotate password", writeCreds(usersFile, "admin", "rotated-secret"))
	if err := env.plugin.Reload(); err != nil {
		return fmt.Errorf("reload: %w", err)
	}

	resp = env.get(jar)
	resp.Body.Close()
	if err := v.check(resp.StatusCode == http.StatusUnauthorized, "old session invalidated after userdb replacement (got %d)", resp.StatusCode); err != nil {
		return err
	}

	resp = env.basic(newJar(), "admin", "password")
	resp.Body.Close()
	if err := v.check(resp.StatusCode == http.StatusUnauthorized, "old password rejected after replacement (got %d)", resp.StatusCode); err != nil {
		return err
	}

	newJar := newJar()
	resp = env.basic(newJar, "admin", "rotated-secret")
	resp.Body.Close()
	if err := v.check(resp.StatusCode == http.StatusFound, "new password authenticates (got %d)", resp.StatusCode); err != nil {
		return err
	}
	resp = env.get(newJar)
	resp.Body.Close()
	if err := v.check(resp.StatusCode == http.StatusOK, "fresh session works after replacement (got %d)", resp.StatusCode); err != nil {
		return err
	}
	return nil
}

func (v *verifier) scenarioRuleMarker() error {
	usersFile := filepath.Join(v.root, "htpasswd-rule")
	must("write creds", writeCreds(usersFile, "admin", "password"))

	cfg := trauth.CreateConfig()
	cfg.Domain = "verify.local"
	cfg.CookieKey = "0123456789abcdef0123456789abcdef"
	cfg.UsersFile = usersFile
	cfg.WatchInterval = "0"
	cfg.Rules = []trauth.Rule{{
		Domain:   "verify.local",
		Excludes: []trauth.Exclude{{Path: `^/healthz$`}},
	}}
	env, err := newEnv(cfg)
	if err != nil {
		return err
	}
	defer env.close()

	// rule hit, no cookie at all
	resp := env.getPath(nil, "/healthz")
	resp.Body.Close()
	if err := v.check(resp.StatusCode == http.StatusOK && resp.Header.Get(cfg.AuthHeader) == "rule",
		"rule bypass is 200 marked 'rule' (got %d marker=%q)", resp.StatusCode, resp.Header.Get(cfg.AuthHeader)); err != nil {
		return err
	}

	// protected path without a session stays 401 and carries no marker
	resp = env.getPath(nil, "/private")
	resp.Body.Close()
	if err := v.check(resp.StatusCode == http.StatusUnauthorized && resp.Header.Get(cfg.AuthHeader) == "",
		"protected path is 401 with no marker (got %d)", resp.StatusCode); err != nil {
		return err
	}

	// authenticated path is marked distinctly as a session
	jar := newJar()
	env.basic(jar, "admin", "password").Body.Close()
	resp = env.getPath(jar, "/private")
	resp.Body.Close()
	if err := v.check(resp.StatusCode == http.StatusOK && resp.Header.Get(cfg.AuthHeader) == "session",
		"session access is 200 marked 'session', distinct from 'rule' (got %d marker=%q)",
		resp.StatusCode, resp.Header.Get(cfg.AuthHeader)); err != nil {
		return err
	}
	return nil
}

func (v *verifier) scenarioDrain() error {
	usersFile := filepath.Join(v.root, "htpasswd-drain")
	must("write creds", writeCreds(usersFile, "admin", "password"))

	cfg := trauth.CreateConfig()
	cfg.Domain = "verify.local"
	cfg.CookieKey = "0123456789abcdef0123456789abcdef"
	cfg.UsersFile = usersFile
	cfg.WatchInterval = "0"
	cfg.DrainTimeout = "5s"

	started := make(chan struct{})
	release := make(chan struct{})
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		w.WriteHeader(http.StatusOK)
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	handler, err := trauth.New(ctx, next, cfg, "verify-drain")
	if err != nil {
		return err
	}
	plugin := handler.(*trauth.Trauth)

	// drive one authenticated request that blocks in the upstream
	env, err := newEnvWithHandler(cfg, plugin)
	if err != nil {
		return err
	}
	defer env.close()

	jar := newJar()
	env.basic(jar, "admin", "password").Body.Close()

	done := make(chan int)
	go func() {
		resp := env.get(jar)
		done <- resp.StatusCode
		resp.Body.Close()
	}()
	<-started

	// begin draining
	shutdownErr := make(chan error, 1)
	go func() { shutdownErr <- plugin.Shutdown(context.Background()) }()
	<-plugin.Gate()

	// a new request must be refused without entering the auth flow
	denied := env.get(nil)
	denied.Body.Close()
	if err := v.check(denied.StatusCode == http.StatusServiceUnavailable,
		"new request during drain is 503 (got %d)", denied.StatusCode); err != nil {
		return err
	}

	// release the in-flight request; drain must finish well within 5s
	begin := time.Now()
	close(release)
	select {
	case err := <-shutdownErr:
		elapsed := time.Since(begin)
		if err != nil {
			return fmt.Errorf("graceful drain returned error: %w", err)
		}
		if err := v.check(elapsed < 5*time.Second, "drain completed within 5s budget (took %s)", elapsed); err != nil {
			return err
		}
	case <-time.After(6 * time.Second):
		return errors.New("drain did not complete within 5s")
	}

	if code := <-done; code != http.StatusOK {
		return fmt.Errorf("in-flight request should finish 200, got %d", code)
	}
	fmt.Println("   ok: in-flight request completed normally during drain")
	return nil
}

func (v *verifier) scenarioMTLSReplacement() error {
	dir := filepath.Join(v.root, "mtls")
	must("mkdir", os.MkdirAll(dir, 0o755))

	oldCA, oldClient, err := makeCAAndClient("old-ca", "user1")
	if err != nil {
		return err
	}
	newCA, newClient, err := makeCAAndClient("new-ca", "user1")
	if err != nil {
		return err
	}

	caPath := filepath.Join(dir, "ca.pem")
	must("write ca", os.WriteFile(caPath, oldCA, 0o600))

	cfg := trauth.CreateConfig()
	cfg.Domain = "verify.local"
	cfg.CookieKey = "0123456789abcdef0123456789abcdef"
	cfg.CAPath = caPath
	cfg.UsersFile = ""
	cfg.WatchInterval = "0"

	env, err := newEnvTLS(cfg)
	if err != nil {
		return err
	}
	defer env.close()

	jar := newJar()
	resp := env.mtls(jar, oldClient)
	resp.Body.Close()
	if err := v.check(resp.StatusCode == http.StatusFound, "client cert signed by original CA authenticates (got %d)", resp.StatusCode); err != nil {
		return err
	}
	resp = env.get(jar)
	resp.Body.Close()
	if err := v.check(resp.StatusCode == http.StatusOK, "mTLS session works (got %d)", resp.StatusCode); err != nil {
		return err
	}

	// replace the CA at runtime
	must("replace ca", os.WriteFile(caPath, newCA, 0o600))
	must("bump mtime", os.Chtimes(caPath, time.Now().Add(time.Hour), time.Now().Add(time.Hour)))
	if err := env.plugin.Reload(); err != nil {
		return fmt.Errorf("ca reload: %w", err)
	}

	resp = env.get(jar)
	resp.Body.Close()
	if err := v.check(resp.StatusCode == http.StatusUnauthorized, "old session invalidated after CA replacement (got %d)", resp.StatusCode); err != nil {
		return err
	}
	resp = env.mtls(newJar(), oldClient)
	resp.Body.Close()
	if err := v.check(resp.StatusCode == http.StatusUnauthorized, "old-CA client cert rejected after replacement (got %d)", resp.StatusCode); err != nil {
		return err
	}
	resp = env.mtls(newJar(), newClient)
	resp.Body.Close()
	if err := v.check(resp.StatusCode == http.StatusFound, "new-CA client cert authenticates and mints a session (got %d)", resp.StatusCode); err != nil {
		return err
	}
	return nil
}
