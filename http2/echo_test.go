package http2_test

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	echoh2 "github.com/herrberk/go-http2-streaming/http2"
)

func startServer(t *testing.T) *echoh2.Server {
	t.Helper()
	srv, err := echoh2.NewServer("127.0.0.1:0")
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	srv.Start()
	t.Cleanup(func() { srv.Shutdown(2 * time.Second) })
	return srv
}

// TestConcurrentEchoNoCrosstalk hammers one server with many concurrent
// streams — multiplexed over a single shared connection — each with a
// distinct payload, and requires every echo to match its own upload
// byte-for-byte (client.Post verifies this internally).
func TestConcurrentEchoNoCrosstalk(t *testing.T) {
	srv := startServer(t)
	url := "https://" + srv.Addr() + "/"

	client := echoh2.NewClient()
	defer client.Close()

	const streams = 32
	var wg sync.WaitGroup
	errs := make([]error, streams)
	for i := 0; i < streams; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			size := 100_000 + i*13_371 // distinct sizes, ~100KB..500KB
			data := make([]byte, size)
			for j := range data {
				data[j] = byte(j*31 + i*17)
			}
			n, err := client.Post(context.Background(), url, data)
			if err != nil {
				errs[i] = fmt.Errorf("stream %d: %w", i, err)
			} else if n != int64(size) {
				errs[i] = fmt.Errorf("stream %d: got %d bytes, want %d", i, n, size)
			}
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("stream %d failed: %v", i, err)
		}
	}
}

// TestClientCancelMidUpload cancels a request while the body is still
// streaming and requires a prompt, identifiable failure — no silent hang —
// and that the server releases the request.
func TestClientCancelMidUpload(t *testing.T) {
	srv := startServer(t)
	url := "https://" + srv.Addr() + "/"

	client := echoh2.NewClient()
	defer client.Close()

	pr, pw := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() {
		_, err := client.PostReader(ctx, url, pr, nil)
		errCh <- err
	}()

	// Stream some bytes, then cancel mid-upload.
	if _, err := pw.Write(make([]byte, 64*1024)); err != nil {
		t.Fatalf("pipe write: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	cancel()

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected an error after cancellation, got nil")
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected error wrapping context.Canceled, got: %v", err)
		}
		t.Logf("got expected identifiable failure: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("client hung after cancellation")
	}
	pw.CloseWithError(context.Canceled)

	deadline := time.Now().Add(3 * time.Second)
	for srv.Inflight() != 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if got := srv.Inflight(); got != 0 {
		t.Fatalf("server still has %d in-flight request(s) after client cancel", got)
	}
}

// TestGracefulShutdownCancelsSlowRequests starts a request whose upload
// never finishes, then shuts down with a short grace period: the in-flight
// request must be cancelled (its body released), Shutdown must return, and
// the listening port must be free afterwards.
func TestGracefulShutdownCancelsSlowRequests(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve addr: %v", err)
	}
	addr := ln.Addr().String()
	ln.Close()

	srv, err := echoh2.NewServer(addr)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	srv.Start()

	tr := &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, ForceAttemptHTTP2: true}
	hc := &http.Client{Transport: tr}
	defer tr.CloseIdleConnections()

	// Upload that never completes.
	pr, pw := io.Pipe()
	defer pw.Close()
	req, err := http.NewRequest(http.MethodPost, "https://"+addr+"/", pr)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	reqErr := make(chan error, 1)
	go func() {
		resp, err := hc.Do(req)
		if err != nil {
			reqErr <- err
			return
		}
		defer resp.Body.Close()
		_, err = io.Copy(io.Discard, resp.Body)
		reqErr <- err
	}()
	if _, err := pw.Write(make([]byte, 32*1024)); err != nil {
		t.Fatalf("pipe write: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for srv.Inflight() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if srv.Inflight() == 0 {
		t.Fatal("request never reached the server")
	}

	start := time.Now()
	grace := 300 * time.Millisecond
	if err := srv.Shutdown(grace); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Logf("Shutdown returned: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed > grace+5*time.Second {
		t.Fatalf("Shutdown took too long: %s", elapsed)
	}

	// The stuck request must have been cancelled, not left hanging.
	select {
	case err := <-reqErr:
		t.Logf("in-flight request ended after shutdown with: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight request still hanging after shutdown")
	}
	if got := srv.Inflight(); got != 0 {
		t.Fatalf("%d request(s) still in flight after shutdown", got)
	}

	// The port must be released: rebinding the same address must succeed.
	ln2, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("port not released after shutdown: %v", err)
	}
	ln2.Close()
}

// TestShutdownRejectsNewRequests verifies no new requests are accepted
// once shutdown has completed.
func TestShutdownRejectsNewRequests(t *testing.T) {
	srv := startServer(t)
	url := "https://" + srv.Addr() + "/"

	if err := srv.Shutdown(time.Second); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	client := echoh2.NewClient()
	defer client.Close()
	if _, err := client.Post(context.Background(), url, []byte("x")); err == nil {
		t.Fatal("expected error posting to a shut-down server, got nil")
	}
}
