/*
Copyright © 2024 tux <0xtux@pm.me>
*/

package server

import (
	"context"
	"os"
	"time"

	"github.com/rs/zerolog/log"
)

// Start runs the trok server on addr with default lifecycle settings and
// blocks until a shutdown signal is received.
func Start(addr string) {
	cfg := DefaultConfig()
	cfg.ControlAddr = addr
	cfg.ApplyEnv()
	StartWithConfig(cfg)
}

// StartWithConfig runs the server with the given configuration and performs a
// bounded graceful shutdown on the first termination signal. The process is
// guaranteed to exit within cfg.ExitBudget (3s by default): the shutdown
// sequence drains active sessions for cfg.DrainTimeout, force-closes the
// rest, and a hard watchdog calls os.Exit if anything stalls.
func StartWithConfig(cfg Config) {
	cfg = cfg.WithDefaults()

	srv, err := New(cfg)
	if err != nil {
		log.Fatal().Err(err).Msg("failed to initialize trok server")
	}
	srv.Start()

	sigCh := make(chan os.Signal, 4)
	notifyShutdownSignals(sigCh)

	select {
	case sig := <-sigCh:
		log.Info().Str("signal", sig.String()).Msg("shutdown signal received; beginning graceful drain")
	}

	// Hard backstop: never exceed the exit budget even if a shutdown step
	// or a goroutine refuses to unwind.
	watchdog := time.AfterFunc(cfg.ExitBudget, func() {
		log.Error().Dur("budget", cfg.ExitBudget).Msg("exit budget exhausted; forcing process exit")
		os.Exit(0)
	})
	defer watchdog.Stop()

	// A second signal forces an immediate exit.
	forceDone := make(chan struct{})
	go func() {
		select {
		case sig := <-sigCh:
			log.Warn().Str("signal", sig.String()).Msg("second shutdown signal; forcing immediate exit")
			os.Exit(1)
		case <-forceDone:
		}
	}()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ExitBudget-250*time.Millisecond)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error().Err(err).Msg("error during shutdown")
	}

	close(forceDone)
	log.Info().Msg("trok server exited cleanly")
}
