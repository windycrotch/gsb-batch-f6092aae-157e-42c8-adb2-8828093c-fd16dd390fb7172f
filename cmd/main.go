package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	internal "github.com/dbendit/traefik-forward-auth-plex-sso/internal"

	"github.com/sirupsen/logrus"
)

// shutdownBudget is the maximum time allowed between receiving a termination
// signal and process exit. The acceptance boundary requires exit within 5s;
// the HTTP drain gets a slightly smaller budget so the process always exits
// inside the limit even if Shutdown returns its deadline error.
const shutdownBudget = 4 * time.Second

// Main
func main() {
	// Parse options
	config := internal.NewGlobalConfig()

	// Setup logger
	log := internal.NewDefaultLogger()

	// Perform config validation
	config.Validate()

	// Build server
	server := internal.NewServer()

	addr := fmt.Sprintf(":%d", config.Port)
	httpServer := &http.Server{
		Addr:              addr,
		Handler:           server.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		// Derive request contexts from the server lifecycle context so that
		// canceling it on termination aborts in-flight Plex calls.
		BaseContext: func(net.Listener) context.Context {
			return server.Context()
		},
	}

	// Termination signals: SIGINT (Ctrl+C; on Windows the runtime also maps
	// Ctrl+Break to SIGINT) and SIGTERM (container orchestrator stop, and
	// Windows console close/logoff/shutdown events).
	ctx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	serverErr := make(chan error, 1)
	go func() {
		log.WithField("config", config).Debug("Starting with config")
		log.Infof("Listening on :%d", config.Port)
		err := httpServer.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()

	select {
	case err := <-serverErr:
		// Listener failed (e.g. port in use): nothing to drain.
		log.WithError(err).Fatal("HTTP server failed")
	case <-ctx.Done():
		log.Info("Received termination signal; stopping new requests and draining in-flight callbacks")
		shutdown(log, server, httpServer)
	}
}

// shutdown stops accepting new connections, cancels in-flight outbound work,
// drains active handlers within shutdownBudget and releases registry resources.
// It always returns (and main then returns) well inside the 5s boundary.
func shutdown(log *logrus.Logger, server *internal.Server, httpServer *http.Server) {
	// Cancel the lifecycle context first: in-flight callbacks bound their Plex
	// requests to it and will fail fast rather than committing late sessions.
	server.BeginShutdown()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownBudget)
	defer cancel()

	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.WithError(err).Warn("HTTP drain did not complete within the shutdown budget; exiting anyway")
	} else {
		log.Info("All in-flight requests drained")
	}

	server.Close()
	log.Info("Server stopped")
}
