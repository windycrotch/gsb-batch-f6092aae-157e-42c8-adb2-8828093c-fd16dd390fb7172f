/*
Copyright © 2024 tux <0xtux@pm.me>
*/

package lib

import (
	"io"
	"net"
	"sync"
	"time"
)

// EnableKeepAlive turns on TCP keepalive for a TCP connection so dead peers
// are noticed by the kernel even when no application data flows. Non-TCP
// connections are ignored.
func EnableKeepAlive(c net.Conn) {
	tcp, ok := c.(*net.TCPConn)
	if !ok {
		return
	}
	_ = tcp.SetKeepAlive(true)
	_ = tcp.SetKeepAlivePeriod(30 * time.Second)
}

// Relay pumps bytes between two TCP-like connections in both directions.
//
// The two copy directions run concurrently. As soon as ONE direction reaches
// EOF or fails (meaning one peer ended its side), both underlying connections
// are closed. Closing the connections unblocks the other copy, so no goroutine
// or socket is left dangling. Relay returns only after both copy goroutines
// have stopped and both connections have been closed.
//
// aReader/bReader may be buffered readers wrapping a/b (for example a
// bufio.Reader that already consumed bytes from the wire). When no buffering is
// involved pass the connections themselves as the readers.
func Relay(a net.Conn, aReader io.Reader, b net.Conn, bReader io.Reader) {
	var wg sync.WaitGroup
	wg.Add(2)

	finished := make(chan struct{}, 2)

	go func() {
		defer wg.Done()
		_, _ = io.Copy(b, aReader)
		finished <- struct{}{}
	}()
	go func() {
		defer wg.Done()
		_, _ = io.Copy(a, bReader)
		finished <- struct{}{}
	}()

	// Wait for the first direction to end...
	<-finished

	// ...then tear down both legs. This interrupts the still-running copy.
	_ = a.Close()
	_ = b.Close()

	// Wait for the second copy to notice the closed connections.
	<-finished
	wg.Wait()
}

// RelayConns is the common case where neither side has a buffered reader.
func RelayConns(a, b net.Conn) {
	Relay(a, a, b, b)
}
