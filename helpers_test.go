package trauth

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"
)

// fakeClock is a manually controlled clock used instead of wall time.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
	return c.t
}

// testEnv bundles a plugin instance with the knobs tests need.
type testEnv struct {
	t        *testing.T
	dir      string
	plugin   *Trauth
	server   *httptest.Server
	clock    *fakeClock
	usersFn  string
	caFn     string
	baseURL  string
	tlsConf  *tls.Config
	clientCA *certBundle
}

type certBundle struct {
	certPEM []byte
	keyPEM  []byte
	cert    *x509.Certificate
	key     *rsa.PrivateKey
	tlsCert tls.Certificate
	pool    *x509.CertPool
}

// writeHtpasswd writes a bcrypt htpasswd file containing the given
// user:password pairs. A low bcrypt cost keeps the test suite fast.
func writeHtpasswd(tb testing.TB, path string, creds map[string]string) {
	tb.Helper()

	content := ""
	for user, pass := range creds {
		hash, err := bcrypt.GenerateFromPassword([]byte(pass), bcrypt.MinCost)
		if err != nil {
			tb.Fatalf("bcrypt: %v", err)
		}
		content += fmt.Sprintf("%s:%s\n", user, string(hash))
	}

	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		tb.Fatalf("write htpasswd: %v", err)
	}
}

// certTimeBase is the reference for generated certificate windows. It is
// computed once from the wall clock and truncated to whole minutes. Go's
// chain verification validates the self-signed root as well as the leaf, so
// the root window must strictly contain the leaf window after ASN.1 time
// truncation to whole seconds.
var certTimeBase = time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)

// makeCA creates a self-signed certificate authority.
func makeCA(t *testing.T, cn string) *certBundle {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("ca key: %v", err)
	}

	serial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             certTimeBase,
		NotAfter:              certTimeBase.Add(10 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create ca: %v", err)
	}

	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse ca: %v", err)
	}

	return encodeBundle(t, cert, key)
}

// makeClientCert issues a client certificate signed by the given CA. Its
// validity window is strictly nested inside the CA window.
func makeClientCert(t *testing.T, ca *certBundle, cn string) *certBundle {
	t.Helper()

	caKey := ca.key

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("client key: %v", err)
	}

	serial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             certTimeBase.Add(time.Hour),
		NotAfter:              certTimeBase.Add(5 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  false,
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create client cert: %v", err)
	}

	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse client cert: %v", err)
	}

	return encodeBundle(t, cert, key)
}

func encodeBundle(t *testing.T, cert *x509.Certificate, key *rsa.PrivateKey) *certBundle {
	t.Helper()

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
	keyPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(key),
	})

	tlsCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("keypair: %v", err)
	}

	pool := x509.NewCertPool()
	pool.AddCert(cert)

	return &certBundle{certPEM: certPEM, keyPEM: keyPEM, cert: cert, key: key, tlsCert: tlsCert, pool: pool}
}

// newTestEnv builds a running plugin backed by an httptest server.
func newTestEnv(t *testing.T, config *Config, useTLS bool) *testEnv {
	t.Helper()

	dir := t.TempDir()

	if config == nil {
		config = CreateConfig()
	}

	if config.Domain == "" {
		config.Domain = "example.test"
	}
	// deterministic cookie key so reloads keep decoding old cookies
	config.CookieKey = "0123456789abcdef0123456789abcdef"
	// disable the background watcher unless a test explicitly enabled it
	if config.WatchInterval == "" {
		config.WatchInterval = "0"
	}

	if config.UsersFile != "" {
		// rewrite to a path inside the temp dir when caller used a placeholder
		fn := filepath.Join(dir, "htpasswd")
		if _, err := os.Stat(config.UsersFile); err != nil {
			writeHtpasswd(t, fn, map[string]string{"admin": "password"})
			config.UsersFile = fn
		}
	}

	if config.UsersFile == "" && config.Users == "" && config.CAPath == "" {
		fn := filepath.Join(dir, "htpasswd")
		writeHtpasswd(t, fn, map[string]string{"admin": "password"})
		config.UsersFile = fn
	}

	env := &testEnv{t: t, dir: dir, clock: newFakeClock()}
	env.usersFn = config.UsersFile

	if config.CAPath != "" {
		env.caFn = config.CAPath
	}

	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream", "ok")
		fmt.Fprint(w, "upstream-body")
	})

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	handler, err := New(ctx, next, config, "test-trauth")
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	plugin := handler.(*Trauth)
	plugin.now = env.clock.now
	env.plugin = plugin
	t.Cleanup(func() { _ = plugin.Shutdown(context.Background()) })

	if useTLS {
		serverCA := makeCA(t, "server-ca")
		serverCert := makeClientCert(t, serverCA, "server")
		env.server = httptest.NewUnstartedServer(plugin)
		env.server.TLS = &tls.Config{
			Certificates: []tls.Certificate{serverCert.tlsCert},
			ClientAuth:   tls.RequestClientCert,
			MinVersion:   tls.VersionTLS12,
		}
		env.server.StartTLS()
		env.tlsConf = &tls.Config{
			RootCAs:            serverCert.pool,
			InsecureSkipVerify: true, // hostname is 127.0.0.1, not the cert CN
		}
	} else {
		env.server = httptest.NewServer(plugin)
	}

	env.baseURL = env.server.URL
	t.Cleanup(env.server.Close)

	return env
}

// cookieJar is a minimal, rule-free cookie store keyed by cookie name. It
// ignores domain attribute rules so tests can target 127.0.0.1 directly.
type cookieJar struct {
	mu      sync.Mutex
	cookies map[string]string
}

func newCookieJar() *cookieJar {
	return &cookieJar{cookies: map[string]string{}}
}

func (j *cookieJar) apply(req *http.Request) {
	j.mu.Lock()
	defer j.mu.Unlock()
	for k, v := range j.cookies {
		req.AddCookie(&http.Cookie{Name: k, Value: v})
	}
}

func (j *cookieJar) store(resp *http.Response) {
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, c := range resp.Cookies() {
		if c.MaxAge < 0 {
			delete(j.cookies, c.Name)
			continue
		}
		j.cookies[c.Name] = c.Value
	}
}

func (j *cookieJar) get(name string) (string, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	v, ok := j.cookies[name]
	return v, ok
}

// do performs a request through the optional jar with optional basic auth and
// a client TLS certificate.
func (env *testEnv) do(method, path string, jar *cookieJar, basicUser, basicPass string, clientCert *certBundle) *http.Response {
	env.t.Helper()

	req, err := http.NewRequest(method, env.baseURL+path, nil)
	if err != nil {
		env.t.Fatalf("request: %v", err)
	}
	req.Host = "example.test"

	if jar != nil {
		jar.apply(req)
	}
	if basicUser != "" {
		req.SetBasicAuth(basicUser, basicPass)
	}

	client := &http.Client{
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse // do not follow the auth redirect
		},
	}

	if env.tlsConf != nil {
		conf := env.tlsConf.Clone()
		if clientCert != nil {
			conf.Certificates = []tls.Certificate{clientCert.tlsCert}
		}
		client.Transport = &http.Transport{TLSClientConfig: conf}
	}

	resp, err := client.Do(req)
	if err != nil {
		env.t.Fatalf("http do: %v", err)
	}

	if jar != nil {
		jar.store(resp)
	}
	return resp
}
