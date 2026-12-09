/*
Copyright © 2024 tux <0xtux@pm.me>
*/

package client

import (
	"os"
	"os/signal"

	"github.com/rs/zerolog/log"
)

// Start connects the client control channel to the server, requests the
// public port and blocks until an interrupt signal arrives or the control
// connection is lost. It then closes the control client and returns so the
// process exits cleanly.
func Start(serverAddr, localAddr, remotePort string) {
	trok, err := NewTrokClient(serverAddr, localAddr, remotePort)
	if err != nil {
		log.Fatal().Err(err).Msg("failed to initialize trok client")
	}

	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt)

	trok.Start()
	defer trok.Stop()

	select {
	case <-signalChan:
		log.Info().Msg("interrupt received; stopping trok client")
	case <-trok.ControlLost():
		log.Warn().Msg("control connection lost; trok client exiting")
	}
}
