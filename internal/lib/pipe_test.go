package lib

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"
)

func newPipePair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	a, b := net.Pipe()
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	return a, b
}

// TestRelayBidirectionalEcho verifies bytes flow both ways through Relay.
func TestRelayBidirectionalEcho(t *testing.T) {
	a, aPeer := newPipePair(t)
	b, bPeer := newPipePair(t)

	relayDone := make(chan struct{})
	go func() {
		RelayConns(a, b)
		close(relayDone)
	}()

	payload := []byte("hello-relay")
	if _, err := aPeer.Write(payload); err != nil {
		t.Fatalf("write aPeer: %v", err)
	}
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(bPeer, got); err != nil {
		t.Fatalf("read through relay a->b: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("a->b mismatch: got %q want %q", got, payload)
	}

	reply := []byte("echo-back")
	if _, err := bPeer.Write(reply); err != nil {
		t.Fatalf("write bPeer: %v", err)
	}
	got2 := make([]byte, len(reply))
	if _, err := io.ReadFull(aPeer, got2); err != nil {
		t.Fatalf("read through relay b->a: %v", err)
	}
	if !bytes.Equal(got2, reply) {
		t.Fatalf("b->a mismatch: got %q want %q", got2, reply)
	}

	// End one side; Relay must close both legs and return.
	_ = aPeer.Close()
	select {
	case <-relayDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Relay did not return after one direction ended")
	}

	// The other peer must observe the closed connection.
	if _, err := bPeer.Read(make([]byte, 1)); err == nil {
		t.Fatal("expected bPeer to observe closure after peer ended")
	}
}

// TestRelayClosesBothWhenEitherEnds ensures a half-open peer cannot leave the
// relay goroutine stuck: closing bPeer's write side terminates Relay and
// closes a as well (aPeer reads EOF).
func TestRelayClosesBothWhenEitherEnds(t *testing.T) {
	a, aPeer := newPipePair(t)
	b, bPeer := newPipePair(t)

	relayDone := make(chan struct{})
	go func() { RelayConns(a, b); close(relayDone) }()

	if err := bPeer.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case <-relayDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Relay hung after one leg ended")
	}

	// a was closed by Relay; aPeer must see EOF/error.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_, err := aPeer.Read(make([]byte, 1))
		if err != nil {
			return
		}
	}
	t.Fatal("aPeer did not observe the relay closing its leg")
}
