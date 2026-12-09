package main

import (
	"errors"
	"sync"
	"time"
)

// Clock abstracts time access so backoff behavior is deterministic in tests.
type Clock interface {
	Now() time.Time
}

// systemClock is the production Clock backed by time.Now.
type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

// Sentinel errors returned for requests that are skipped locally while a
// backoff window is open. They never reach the upstream and therefore do not
// consume the upstream call budget.
var (
	errDomainsBackedOff = errors.New("domain-list request skipped: upstream backoff window open")
	errDomainBackedOff  = errors.New("domain metrics request skipped: upstream backoff window open")
)

// domainsBackoffKey tracks the domain-list endpoint independently of the
// per-domain metrics endpoints.
const domainsBackoffKey = "__mailgun_domains__"

// backoffState is the per-target backoff state machine.
//
// Transition model:
//   - A successful call removes the state (breaker closed).
//   - A failed real call increments failures and opens a backoff window.
//   - While the window is open, allow reports false and no upstream call is
//     made.
//   - Once the window elapses, exactly one caller is granted a half-open
//     trial; concurrent callers keep being rejected until the trial reports.
//   - The first failure opens a zero-length window so a single transient
//     failure never delays the very next scrape; sustained failures grow the
//     window exponentially up to the configured maximum.
type backoffState struct {
	failures      int
	openUntil     time.Time
	probeInFlight bool
}

// backoffTracker keeps one backoffState per upstream target (the domain list
// endpoint or an individual domain's metrics endpoint).
type backoffTracker struct {
	mu      sync.Mutex
	entries map[string]*backoffState
	base    time.Duration
	max     time.Duration
	clock   Clock
}

// newBackoffTracker creates a tracker with the given exponential base and
// ceiling. A nil clock uses the wall clock.
func newBackoffTracker(base, max time.Duration, clock Clock) *backoffTracker {
	if clock == nil {
		clock = systemClock{}
	}
	if base <= 0 {
		base = defaultBackoffBase
	}
	if max < base {
		max = base
	}
	return &backoffTracker{
		entries: make(map[string]*backoffState),
		base:    base,
		max:     max,
		clock:   clock,
	}
}

// allow reports whether a request for key may contact the upstream now.
// When the backoff window has elapsed it reserves the single half-open trial
// for this caller.
func (b *backoffTracker) allow(key string) bool {
	now := b.clock.Now()

	b.mu.Lock()
	defer b.mu.Unlock()

	s := b.entries[key]
	if s == nil || s.failures == 0 {
		return true
	}
	if now.Before(s.openUntil) {
		return false
	}
	if s.probeInFlight {
		return false
	}
	s.probeInFlight = true
	return true
}

// recordSuccess closes the breaker for key and clears its backoff state.
// The next scrape can therefore pick up a recovered upstream immediately.
func (b *backoffTracker) recordSuccess(key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.entries, key)
}

// recordFailure records a real upstream failure and schedules the next
// backoff window. Skipped requests (allow == false) never call this.
func (b *backoffTracker) recordFailure(key string) {
	now := b.clock.Now()

	b.mu.Lock()
	defer b.mu.Unlock()

	s := b.entries[key]
	if s == nil {
		s = &backoffState{}
		b.entries[key] = s
	}
	s.failures++

	window := b.backoffWindow(s.failures)
	s.openUntil = now.Add(window)
	s.probeInFlight = false
}

// backoffWindow returns the cooldown for the n-th consecutive failure:
// zero for the first failure (transient blip), then base, 2*base, 4*base,
// ... capped at max.
func (b *backoffTracker) backoffWindow(failures int) time.Duration {
	if failures <= 1 {
		return 0
	}
	window := b.base
	for i := 2; i < failures; i++ {
		if window > b.max/2 {
			return b.max
		}
		window *= 2
	}
	if window > b.max {
		return b.max
	}
	return window
}
