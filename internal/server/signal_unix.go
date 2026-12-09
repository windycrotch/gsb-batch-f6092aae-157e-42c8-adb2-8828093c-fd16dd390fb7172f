//go:build !windows

package server

import (
	"os"
	"os/signal"
	"syscall"
)

// notifyShutdownSignals registers the termination signals that trigger the
// bounded graceful shutdown on Unix-like platforms.
func notifyShutdownSignals(ch chan<- os.Signal) {
	signal.Notify(ch, os.Interrupt, syscall.SIGTERM)
}
