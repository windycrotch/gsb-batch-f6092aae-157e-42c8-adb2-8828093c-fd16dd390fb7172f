package http2

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"sync"
	"time"
)

// Server is a concurrent HTTP/2 streaming echo server.
// Each request's body is echoed back chunk by chunk on its own stream;
// per-request state is fully isolated by net/http, so concurrent streams
// (on the same or different connections) never interfere with each other.
type Server struct {
	srv *http.Server
	ln  net.Listener

	mu       sync.Mutex
	inflight map[*inflightRequest]struct{}

	done chan struct{}
}

// inflightRequest is a handle to one request being served; its pointer
// identity is used as the map key (func values are not comparable).
type inflightRequest struct {
	cancel context.CancelFunc
}

// NewServer creates a Server listening on addr (e.g. ":10000" or
// "127.0.0.1:0" for an ephemeral port). A self-signed certificate is
// generated in memory, so no on-disk cert/key pair is required.
func NewServer(addr string) (*Server, error) {
	cert, err := selfSignedCert()
	if err != nil {
		return nil, err
	}

	s := &Server{
		inflight: make(map[*inflightRequest]struct{}),
		done:     make(chan struct{}),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", s.echoHandler)

	s.srv = &http.Server{
		Handler:   mux,
		TLSConfig: &tls.Config{Certificates: []tls.Certificate{cert}},
	}
	// ServeTLS automatically negotiates HTTP/2 via ALPN.

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s.ln = ln
	return s, nil
}

// Addr returns the address the server is bound to.
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Start begins serving in a background goroutine.
func (s *Server) Start() {
	go func() {
		// Certificates come from TLSConfig, so no file paths are needed.
		err := s.srv.ServeTLS(s.ln, "", "")
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("http2 server: serve error: %v", err)
		}
		close(s.done)
	}()
}

// Shutdown stops accepting new connections and requests, lets in-flight
// requests finish within timeout, then cancels whatever is still running
// (releasing their request bodies and connections) and waits for the
// listener to be fully released. After Shutdown returns, the port is free.
func (s *Server) Shutdown(timeout time.Duration) error {
	// Arm a timer that cancels in-flight request contexts and force-closes
	// their connections once the grace period expires. Closing the
	// connections is what actually unblocks handlers stuck in Body.Read;
	// cancelling a derived context alone cannot.
	force := make(chan struct{})
	go func() {
		select {
		case <-time.After(timeout):
			s.cancelInflight()
			s.srv.Close()
		case <-force:
		}
	}()

	// Backstop slightly beyond the forced close so Shutdown cannot hang.
	ctx, cancel := context.WithTimeout(context.Background(), timeout+5*time.Second)
	defer cancel()
	err := s.srv.Shutdown(ctx)
	close(force)

	// Make sure nothing is left running even if Shutdown returned early.
	s.cancelInflight()
	<-s.done
	return err
}

// Done is closed once the serving loop has fully exited.
func (s *Server) Done() <-chan struct{} { return s.done }

func (s *Server) track(cancel context.CancelFunc) *inflightRequest {
	r := &inflightRequest{cancel: cancel}
	s.mu.Lock()
	s.inflight[r] = struct{}{}
	s.mu.Unlock()
	return r
}

func (s *Server) untrack(r *inflightRequest) {
	s.mu.Lock()
	delete(s.inflight, r)
	s.mu.Unlock()
}

func (s *Server) cancelInflight() {
	s.mu.Lock()
	reqs := make([]*inflightRequest, 0, len(s.inflight))
	for r := range s.inflight {
		reqs = append(reqs, r)
	}
	s.mu.Unlock()
	for _, r := range reqs {
		r.cancel()
	}
}

// Inflight returns the number of requests currently being served.
func (s *Server) Inflight() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.inflight)
}

func (s *Server) echoHandler(w http.ResponseWriter, req *http.Request) {
	// We only accept HTTP/2!
	if req.ProtoMajor != 2 {
		http.Error(w, "HTTP/2 required", http.StatusHTTPVersionNotSupported)
		return
	}
	if req.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}

	// Derive a cancellable context so shutdown can abort this stream, and
	// register it as in-flight. All state here is per-request: nothing is
	// shared between concurrent streams.
	ctx, cancel := context.WithCancel(req.Context())
	tracked := s.track(cancel)
	defer func() {
		s.untrack(tracked)
		cancel()
	}()

	// Always close the request body, including on mid-upload disconnects,
	// so no request body is ever left unreleased.
	defer req.Body.Close()

	flusher, canFlush := w.(http.Flusher)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)

	buf := make([]byte, 32*1024)
	for {
		// Bail out promptly if the client went away or shutdown cancelled us.
		select {
		case <-ctx.Done():
			return
		default:
		}

		n, rerr := req.Body.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return
			}
			if canFlush {
				flusher.Flush()
			}
		}
		if rerr != nil {
			// io.EOF: full body echoed. Any other error (client reset,
			// cancelled context, ...) also ends the stream; the deferred
			// Close releases the request body either way.
			if rerr != io.EOF && !errors.Is(rerr, context.Canceled) {
				log.Printf("http2 server: stream read error: %v", rerr)
			}
			return
		}
	}
}

func selfSignedCert() (tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return tls.Certificate{}, err
	}
	tmpl := x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "localhost"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, nil
}
