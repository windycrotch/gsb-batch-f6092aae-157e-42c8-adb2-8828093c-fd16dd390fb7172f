package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"time"

	trauth "github.com/leonjza/trauth"
	"golang.org/x/crypto/bcrypt"
)

func bcryptHash(password string, cost int) (string, error) {
	b, err := bcrypt.GenerateFromPassword([]byte(password), cost)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// jar is a minimal name-keyed cookie container that ignores domain rules so
// the harness can target the 127.0.0.1 test server directly.
type jar struct{ cookies map[string]string }

func newJar() *jar { return &jar{cookies: map[string]string{}} }

func (j *jar) apply(req *http.Request) {
	for k, v := range j.cookies {
		req.AddCookie(&http.Cookie{Name: k, Value: v})
	}
}

func (j *jar) store(resp *http.Response) {
	for _, c := range resp.Cookies() {
		if c.MaxAge < 0 {
			delete(j.cookies, c.Name)
			continue
		}
		j.cookies[c.Name] = c.Value
	}
}

// clientCert carries a PEM client certificate/key pair usable by a TLS client.
type clientCert struct {
	tlsCert tls.Certificate
	caPEM   []byte
}

type env struct {
	server *httptest.Server
	plugin *trauth.Trauth
	client *http.Client
	useTLS bool
}

func newEnv(cfg *trauth.Config) (*env, error) {
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream", "ok")
		w.WriteHeader(http.StatusOK)
	})
	handler, err := trauth.New(context.Background(), next, cfg, "verify")
	if err != nil {
		return nil, err
	}
	return newEnvWithHandler(cfg, handler.(*trauth.Trauth))
}

func newEnvWithHandler(cfg *trauth.Config, plugin *trauth.Trauth) (*env, error) {
	server := httptest.NewServer(plugin)
	return &env{
		server: server,
		plugin: plugin,
		client: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}},
	}, nil
}

func newEnvTLS(cfg *trauth.Config) (*env, error) {
	serverCA, err := selfSignedCA("verify-server-ca")
	if err != nil {
		return nil, err
	}
	serverCert, err := signedLeaf(serverCA, "verify-server")
	if err != nil {
		return nil, err
	}

	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream", "ok")
		w.WriteHeader(http.StatusOK)
	})
	handler, err := trauth.New(context.Background(), next, cfg, "verify-tls")
	if err != nil {
		return nil, err
	}
	plugin := handler.(*trauth.Trauth)

	server := httptest.NewUnstartedServer(plugin)
	server.TLS = &tls.Config{
		Certificates: []tls.Certificate{serverCert.tlsCert},
		ClientAuth:   tls.RequestClientCert,
		MinVersion:   tls.VersionTLS12,
	}
	server.StartTLS()

	return &env{
		server: server,
		plugin: plugin,
		useTLS: true,
		client: &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			Transport:     &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}},
		},
	}, nil
}

func (e *env) close() { e.server.Close() }

func (e *env) do(jar *jar, path, user, pass string, cert *clientCert) *http.Response {
	req, err := http.NewRequest(http.MethodGet, e.server.URL+path, nil)
	if err != nil {
		fatalf("request: %v", err)
	}
	req.Host = "verify.local"
	if jar != nil {
		jar.apply(req)
	}
	if user != "" {
		req.SetBasicAuth(user, pass)
	}
	if cert != nil {
		conf := &tls.Config{InsecureSkipVerify: true, Certificates: []tls.Certificate{cert.tlsCert}}
		e.client.Transport = &http.Transport{TLSClientConfig: conf}
	}
	resp, err := e.client.Do(req)
	if err != nil {
		fatalf("http: %v", err)
	}
	if jar != nil {
		jar.store(resp)
	}
	return resp
}

func (e *env) get(jar *jar) *http.Response                  { return e.do(jar, "/", "", "", nil) }
func (e *env) getPath(jar *jar, path string) *http.Response { return e.do(jar, path, "", "", nil) }
func (e *env) basic(jar *jar, user, pass string) *http.Response {
	return e.do(jar, "/", user, pass, nil)
}
func (e *env) mtls(jar *jar, cert *clientCert) *http.Response {
	return e.do(jar, "/", "", "", cert)
}

// ---- certificate generation -------------------------------------------------

type caBundle struct {
	cert    *x509.Certificate
	key     *rsa.PrivateKey
	certPEM []byte
}

func selfSignedCA(cn string) (*caBundle, error) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, err
	}
	base := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	serial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             base,
		NotAfter:              base.Add(10 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	return &caBundle{
		cert:    cert,
		key:     key,
		certPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}, nil
}

func signedLeaf(ca *caBundle, cn string) (*clientCert, error) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, err
	}
	base := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	serial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             base.Add(time.Hour),
		NotAfter:              base.Add(5 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		return nil, err
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	tlsCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, err
	}
	return &clientCert{tlsCert: tlsCert, caPEM: ca.certPEM}, nil
}

func makeCAAndClient(caCN, clientCN string) (caPEM []byte, client *clientCert, err error) {
	ca, err := selfSignedCA(caCN)
	if err != nil {
		return nil, nil, err
	}
	client, err = signedLeaf(ca, clientCN)
	if err != nil {
		return nil, nil, err
	}
	return ca.certPEM, client, nil
}
