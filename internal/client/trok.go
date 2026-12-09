/*
Copyright © 2024 tux <0xtux@pm.me>
*/

package client

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog/log"
	"github.com/tuxdotrs/trok/internal/lib"
)

// dialTimeout is the maximum time the client waits to reach the local upstream
// or the server's claim port. Loopback connects normally succeed immediately;
// the timeout only prevents a goroutine from hanging forever.
const dialTimeout = 10 * time.Second

type Trok struct {
	controlClient *TCPClient
	serverAddr    string
	localAddr     string
	remotePort    string

	// lost is closed once the long-lived control connection handler returns
	// (server gone, connection reset, ...). Start waits on it alongside the
	// interrupt signal so the client does not linger as a zombie.
	lost     chan struct{}
	lostOnce sync.Once

	// OnEHLO, if set, is called with the public port assigned by the server
	// after a successful HELO. Used by tests/tooling; the CLI only logs it.
	OnEHLO func(port int)
}

func NewTrokClient(serverAddr, localAddr, remotePort string) (*Trok, error) {
	controlClient, err := NewTCPClient(normalizeAddr(serverAddr), "Controller")

	return &Trok{
		controlClient: controlClient,
		serverAddr:    normalizeAddr(serverAddr),
		localAddr:     normalizeAddr(localAddr),
		remotePort:    remotePort,
		lost:          make(chan struct{}),
	}, err
}

// ControlLost returns a channel closed when the control connection is gone.
func (t *Trok) ControlLost() <-chan struct{} { return t.lost }

func (t *Trok) markLost() {
	t.lostOnce.Do(func() { close(t.lost) })
}

func (t *Trok) Start() {
	go t.controlClient.Start(t.ControlConnHandler)
	host := strings.Split(t.serverAddr, ":")[0]
	log.Info().Msgf("started Trok client -> server %s, local %s, requested public port %s",
		host, t.localAddr, t.remotePort)
}

func (t *Trok) Stop() {
	if t.controlClient != nil && t.controlClient.conn != nil {
		_ = t.controlClient.Stop()
	}
	log.Info().Msgf("stopped Trok client")
}

// normalizeAddr turns a bare ":port" (as produced by `trok tcp 3000`) into
// "127.0.0.1:port": the client and the local service run on the same machine,
// and binding/dialing the unspecified address is not uniformly treated as
// loopback across platforms (notably Windows). Host-bearing addresses are
// returned unchanged.
func normalizeAddr(addr string) string {
	addr = strings.TrimSpace(addr)
	if strings.HasPrefix(addr, ":") {
		return "127.0.0.1" + addr
	}
	return addr
}

func (t *Trok) ControlConnHandler(conn net.Conn) {
	p := lib.InitProtocolHandler(conn)

	if err := p.WriteMessage(&lib.Message{CMD: "HELO", ARG: t.remotePort}); err != nil {
		log.Error().Err(err).Msg("failed to send HELO; control connection unusable")
		t.markLost()
		return
	}

	defer t.markLost()

	for {
		m, err := p.ReadMessage()
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				log.Warn().Msgf("control connection timed out: %s", conn.RemoteAddr())
			} else {
				log.Info().Msgf("control connection closed: %s", err)
			}
			return
		}

		switch m.CMD {
		case "EHLO":
			t.handleCMDEHLO(m)

		case "CNCT":
			go t.handleCMDCNCT(m)

		case "ERR":
			t.handleCMDERR(m, conn)

		default:
			log.Info().Msgf("invalid command: %s", m.CMD)
		}
	}
}

func (t *Trok) handleCMDEHLO(m *lib.Message) {
	port, err := strconv.Atoi(m.ARG)
	if err != nil {
		log.Warn().Msgf("[CMD] %s [ARG] %s (non-numeric port)", m.CMD, m.ARG)
		return
	}
	host := strings.Split(t.serverAddr, ":")[0]
	log.Info().Msgf("public endpoint assigned: %s:%d", host, port)
	if t.OnEHLO != nil {
		t.OnEHLO(port)
	}
}

// handleCMDCNCT opens the two legs of one tunnel session:
//   - upstream:  the local service the user wants to expose;
//   - downstream: a fresh connection to the server control port carrying the
//     ACPT claim, which becomes the server-side tunnel leg.
//
// Once claimed, lib.Relay pumps both directions and closes every socket as soon
// as either direction ends, so no dangling connections remain.
func (t *Trok) handleCMDCNCT(m *lib.Message) {
	log.Info().Msgf("[CMD] CNCT [ARG] %s: establishing tunnel", m.ARG)

	upStream, err := net.DialTimeout("tcp", t.localAddr, dialTimeout)
	if err != nil {
		log.Error().Err(err).Msgf("can't connect to upstream socket %s", t.localAddr)
		return
	}
	lib.EnableKeepAlive(upStream)

	downStream, err := net.DialTimeout("tcp", t.serverAddr, dialTimeout)
	if err != nil {
		log.Error().Err(err).Msgf("can't connect to server claim port %s", t.serverAddr)
		_ = upStream.Close()
		return
	}
	lib.EnableKeepAlive(downStream)

	if _, err := downStream.Write([]byte(fmt.Sprintf("ACPT %s\n", m.ARG))); err != nil {
		log.Error().Err(err).Msg("failed to send ACPT")
		_ = upStream.Close()
		_ = downStream.Close()
		return
	}

	// Relay returns after one direction ended and both legs were closed;
	// closing here is idempotent and releases resources promptly.
	lib.RelayConns(upStream, downStream)
	_ = upStream.Close()
	_ = downStream.Close()
	log.Info().Msgf("tunnel session %s ended", m.ARG)
}

func (t *Trok) handleCMDERR(m *lib.Message, conn net.Conn) {
	log.Error().Msgf("server rejected control request: [CMD] %s [ARG] %s; exiting client", m.CMD, m.ARG)
	_ = conn.Close()
	os.Exit(1)
}
