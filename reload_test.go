package trauth

import (
	"net/http"
	"os"
	"testing"
	"time"
)

// bumpMTime makes modtime based change detection deterministic regardless of
// filesystem timestamp granularity.
func bumpMTime(t *testing.T, path string) {
	t.Helper()

	future := time.Now().Add(time.Hour)
	if err := os.Chtimes(path, future, future); err != nil {
		t.Fatalf("chtimes: %v", err)
	}
}

func TestPasswordChangeInvalidatesOldSession(t *testing.T) {
	env := newTestEnv(t, nil, false)
	jar := login(t, env)

	// replace the password database: admin now has a new password
	writeHtpasswd(t, env.usersFn, map[string]string{"admin": "new-password"})
	bumpMTime(t, env.usersFn)

	if err := env.plugin.Reload(); err != nil {
		t.Fatalf("reload: %v", err)
	}

	// the cookie minted under the old database must no longer pass
	resp := env.do(http.MethodGet, "/", jar, "", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("stale session after userdb replacement expected 401, got %d", resp.StatusCode)
	}

	// old password fails the challenge against the new database
	oldJar := newCookieJar()
	resp = env.do(http.MethodGet, "/", oldJar, "admin", "password", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("old password expected 401 after reload, got %d", resp.StatusCode)
	}

	// new password establishes a fresh session
	newJar := newCookieJar()
	resp = env.do(http.MethodGet, "/", newJar, "admin", "new-password", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("new password expected 302, got %d", resp.StatusCode)
	}

	resp = env.do(http.MethodGet, "/", newJar, "", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("fresh session expected 200, got %d", resp.StatusCode)
	}
}

func TestUserRemovedInvalidatesOldSession(t *testing.T) {
	env := newTestEnv(t, nil, false)
	jar := login(t, env)

	// database no longer contains admin at all
	writeHtpasswd(t, env.usersFn, map[string]string{"someoneelse": "secret"})
	bumpMTime(t, env.usersFn)

	if err := env.plugin.Reload(); err != nil {
		t.Fatalf("reload: %v", err)
	}

	resp := env.do(http.MethodGet, "/", jar, "", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("removed user's session expected 401, got %d", resp.StatusCode)
	}

	resp = env.do(http.MethodGet, "/", jar, "admin", "password", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("removed user credentials expected 401, got %d", resp.StatusCode)
	}
}

func TestBrokenReplacementKeepsPreviousState(t *testing.T) {
	env := newTestEnv(t, nil, false)
	jar := login(t, env)
	epochBefore := env.plugin.active().epoch

	// remove the credential source entirely: the rebuild must fail instead
	// of serving a half-built state.
	if err := os.Remove(env.usersFn); err != nil {
		t.Fatalf("remove: %v", err)
	}

	if err := env.plugin.Reload(); err == nil {
		t.Fatal("expected reload of a missing userdb to fail")
	}

	// the previous snapshot must still be authoritative
	if env.plugin.active().epoch != epochBefore {
		t.Fatal("failed reload must not roll the epoch")
	}

	resp := env.do(http.MethodGet, "/", jar, "", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("existing session expected to keep working after failed reload, got %d", resp.StatusCode)
	}

	// restore a valid database and reload
	writeHtpasswd(t, env.usersFn, map[string]string{"admin": "password"})
	bumpMTime(t, env.usersFn)
	if err := env.plugin.Reload(); err != nil {
		t.Fatalf("restoring reload: %v", err)
	}
}

func TestCAReplacementReEvaluatesClientCerts(t *testing.T) {
	dir := t.TempDir()

	oldCA := makeCA(t, "old-ca")
	newCA := makeCA(t, "new-ca")
	oldClient := makeClientCert(t, oldCA, "user1")
	newClient := makeClientCert(t, newCA, "user1")

	caPath := dir + "/ca.pem"
	if err := os.WriteFile(caPath, oldCA.certPEM, 0o600); err != nil {
		t.Fatalf("write ca: %v", err)
	}

	cfg := CreateConfig()
	cfg.CAPath = caPath
	cfg.Users = "" // mTLS only
	cfg.UsersFile = ""
	env := newTestEnv(t, cfg, true)

	// client cert from the original CA authenticates
	jar := newCookieJar()
	resp := env.do(http.MethodGet, "/", jar, "", "", oldClient)
	resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("mTLS login expected 302, got %d", resp.StatusCode)
	}

	// session cookie works on a plain subsequent request
	resp = env.do(http.MethodGet, "/", jar, "", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("mTLS session expected 200, got %d", resp.StatusCode)
	}

	// swap the CA
	if err := os.WriteFile(caPath, newCA.certPEM, 0o600); err != nil {
		t.Fatalf("write new ca: %v", err)
	}
	bumpMTime(t, caPath)
	if err := env.plugin.Reload(); err != nil {
		t.Fatalf("ca reload: %v", err)
	}

	// old session invalidated by the epoch bump
	resp = env.do(http.MethodGet, "/", jar, "", "", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("session under replaced CA expected 401, got %d", resp.StatusCode)
	}

	// a cert signed by the old CA must now fail verification
	resp = env.do(http.MethodGet, "/", jar, "", "", oldClient)
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("old-CA client cert expected 401 after CA replacement, got %d", resp.StatusCode)
	}

	// a cert signed by the new CA succeeds and mints a new session
	resp = env.do(http.MethodGet, "/", jar, "", "", newClient)
	resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("new-CA client cert expected 302, got %d", resp.StatusCode)
	}
}

func TestUntrustedClientCertRejected(t *testing.T) {
	dir := t.TempDir()

	trustedCA := makeCA(t, "trusted")
	rogueCA := makeCA(t, "rogue")
	rogueClient := makeClientCert(t, rogueCA, "evil")

	caPath := dir + "/ca.pem"
	if err := os.WriteFile(caPath, trustedCA.certPEM, 0o600); err != nil {
		t.Fatalf("write ca: %v", err)
	}

	cfg := CreateConfig()
	cfg.CAPath = caPath
	cfg.UsersFile = ""
	env := newTestEnv(t, cfg, true)

	resp := env.do(http.MethodGet, "/", nil, "", "", rogueClient)
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("untrusted client cert expected 401, got %d", resp.StatusCode)
	}
}

func TestWatcherPicksUpReplacement(t *testing.T) {
	cfg := CreateConfig()
	cfg.WatchInterval = "100ms"
	env := newTestEnv(t, cfg, false)
	jar := login(t, env)

	writeHtpasswd(t, env.usersFn, map[string]string{"admin": "rotated"})
	bumpMTime(t, env.usersFn)

	// wait for the polling watcher to reload and invalidate the epoch
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		resp := env.do(http.MethodGet, "/", jar, "", "", nil)
		resp.Body.Close()
		if resp.StatusCode == http.StatusUnauthorized {
			return // watcher observed the replacement and killed the session
		}
		time.Sleep(50 * time.Millisecond)
	}

	t.Fatal("watcher did not pick up the user database replacement in time")
}

func TestNoPerRequestFileReads(t *testing.T) {
	env := newTestEnv(t, nil, false)
	jar := login(t, env)

	stateBefore := env.plugin.active()

	for i := 0; i < 50; i++ {
		resp := env.do(http.MethodGet, "/", jar, "", "", nil)
		resp.Body.Close()
	}

	// with watcher disabled, the snapshot pointer and its pool must be stable
	if env.plugin.active() != stateBefore {
		t.Fatal("runtime snapshot must not change without a reload")
	}
}
