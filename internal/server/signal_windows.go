//go:build windows

package server

import (
	"os"
	"os/signal"
)

// notifyShutdownSignals registers the console control event that carries a
// shutdown request on Windows. In the Go Windows runtime both CTRL_C_EVENT
// (Ctrl+C in the attached console) and CTRL_BREAK_EVENT (sent to a process
// group created with CREATE_NEW_PROCESS_GROUP, e.g. by an automated harness)
// are delivered as os.Interrupt (SIGINT), so notifying os.Interrupt covers
// both interactive and scripted shutdown.
func notifyShutdownSignals(ch chan<- os.Signal) {
	signal.Notify(ch, os.Interrupt)
}
