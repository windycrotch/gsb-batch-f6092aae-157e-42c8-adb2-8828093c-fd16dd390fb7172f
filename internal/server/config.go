/*
Copyright © 2024 tux <0xtux@pm.me>
*/

package server

import (
	"os"
	"time"
)

// Config tunes the observable lifecycle of public sessions.
type Config struct {
	// ControlAddr is the address the control listener binds. Both the
	// long-lived client control connections (HELO) and the per-session
	// claim connections (ACPT) connect here.
	ControlAddr string

	// WebAddr is the address of the optional embedded web UI. Empty or
	// "off" disables it.
	WebAddr string

	// PendingTimeout is the maximum time a visitor connection may stay in
	// the registered-but-unclaimed state. When it elapses the server closes
	// the visitor connection itself.
	PendingTimeout time.Duration

	// DrainTimeout is the bounded window granted to already-forwarding
	// sessions to finish naturally after shutdown begins. Sessions still
	// active when it expires are force-closed.
	DrainTimeout time.Duration

	// ExitBudget is the hard upper bound from signal receipt to process
	// exit. It must stay <= the acceptance contract (3 seconds).
	ExitBudget time.Duration
}

// DefaultConfig returns the production defaults. The pending timeout is the
// explicit "claim ceiling" for idle visitors; the drain window leaves enough
// headroom inside the 3 second exit budget for forced cleanup and process
// teardown.
func DefaultConfig() Config {
	return Config{
		ControlAddr:     "0.0.0.0:1337",
		WebAddr:         ":1338",
		PendingTimeout:  5 * time.Second,
		DrainTimeout:    2 * time.Second,
		ExitBudget:      3 * time.Second,
	}
}

// WithDefaults fills zero-valued durations/addresses with the defaults.
func (c Config) WithDefaults() Config {
	d := DefaultConfig()
	if c.ControlAddr == "" {
		c.ControlAddr = d.ControlAddr
	}
	if c.WebAddr != "" && c.WebAddr != "off" {
		// keep explicit value (including ":0" style addresses)
	} else if c.WebAddr == "" {
		c.WebAddr = d.WebAddr
	}
	if c.PendingTimeout <= 0 {
		c.PendingTimeout = d.PendingTimeout
	}
	if c.DrainTimeout <= 0 {
		c.DrainTimeout = d.DrainTimeout
	}
	if c.ExitBudget <= 0 {
		c.ExitBudget = d.ExitBudget
	}
	// The drain window can never consume the whole exit budget; reserve a
	// small margin for forced close and process exit.
	if c.DrainTimeout >= c.ExitBudget {
		c.DrainTimeout = c.ExitBudget - 200*time.Millisecond
		if c.DrainTimeout <= 0 {
			c.DrainTimeout = c.ExitBudget / 2
		}
	}
	return c
}

// ApplyEnv overrides unset... actually applies environment variables when set.
// It is used by the plain Start(addr) entry point; the CLI wires flags
// directly.
func (c *Config) ApplyEnv() {
	if v := os.Getenv("TROK_PENDING_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			c.PendingTimeout = d
		}
	}
	if v := os.Getenv("TROK_DRAIN_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			c.DrainTimeout = d
		}
	}
	if v := os.Getenv("TROK_EXIT_BUDGET"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			c.ExitBudget = d
		}
	}
	if v := os.Getenv("TROK_WEB_ADDR"); v != "" {
		c.WebAddr = v
	}
}
