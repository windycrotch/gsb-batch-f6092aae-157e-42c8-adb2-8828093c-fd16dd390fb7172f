package trauth

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/sessions"
	htpasswd "github.com/tg123/go-htpasswd"
)

const (
	defaultIdleTimeout     = time.Hour
	defaultAbsoluteTimeout = 24 * time.Hour
	defaultWatchInterval   = 5 * time.Second
	defaultDrainTimeout    = 5 * time.Second

	defaultAuthHeader = "X-Trauth-Auth"

	// marker values written to the configurable decision header.
	markerRule    = "rule"
	markerSession = "session"
	markerBasic   = "basic"
	markerMTLS    = "mtls"
)

// runtimeState is an immutable snapshot of everything a request needs to make
// an authentication decision. Snapshots are swapped atomically so in-flight
// requests keep using the snapshot they started with while new requests pick
// up replacement credentials immediately.
type runtimeState struct {
	htpasswd    *htpasswd.File
	certPool    *x509.CertPool
	cookieStore *sessions.CookieStore

	// usersModTime / caModTime remember the source files a snapshot was
	// built from so the watcher can detect replacements.
	usersModTime time.Time
	caModTime    time.Time

	// epoch is stamped into every session on issue/refresh and checked on
	// validation. Bumping it on credential replacement invalidates every
	// session minted under the previous user database / CA.
	epoch uint64

	// identity of the source files this snapshot was built from, for logs.
	usersFile string
	caPath    string
}

// buildState constructs a fresh runtimeState from the supplied configuration.
// The previous snapshot (nil on first build) is consulted only to roll the
// epoch forward whenever a credential source actually changed and to inherit
// the cookie store (the signing key never changes on reload).
func buildState(config *Config, prev *runtimeState) (*runtimeState, error) {

	state := &runtimeState{
		cookieStore: config.cookieStore,
		usersFile:   config.UsersFile,
		caPath:      config.CAPath,
	}

	if prev != nil {
		state.epoch = prev.epoch
	}

	// htpasswd setup. Inline Users are parsed directly. UsersFile is read
	// and parsed fresh on every build; the resulting *htpasswd.File is then
	// treated as immutable and never re-read per request.
	switch {
	case config.Users != "":
		credentials, err := htpasswd.NewFromReader(
			strings.NewReader(config.Users), htpasswd.DefaultSystems, nil)
		if err != nil {
			return nil, fmt.Errorf("failed to parse users configuration for '%s': %w", config.Domain, err)
		}

		state.htpasswd = credentials

	case config.UsersFile != "":
		info, err := os.Stat(config.UsersFile)
		if err != nil {
			return nil, fmt.Errorf("failed to stat usersfile for '%s': %w", config.Domain, err)
		}

		credentials, err := htpasswd.New(config.UsersFile, htpasswd.DefaultSystems, nil)
		if err != nil {
			return nil, fmt.Errorf("failed to parse users configuration for domain '%s': %w",
				config.Domain, err)
		}

		state.htpasswd = credentials
		state.usersModTime = info.ModTime()

		if prev != nil && prev.htpasswd != nil && !prev.usersModTime.Equal(state.usersModTime) {
			state.epoch = prev.epoch + 1
		}
	}

	// ca cert reading. The pool is built once per snapshot and reused for
	// every mTLS verification; it is never rebuilt per request.
	if config.CAPath != "" {
		info, err := os.Stat(config.CAPath)
		if err != nil {
			return nil, fmt.Errorf("failed to stat ca certificate for '%s': %w", config.Domain, err)
		}

		cert, err := os.ReadFile(config.CAPath)
		if err != nil {
			return nil, fmt.Errorf("failed to read ca_cert with error: %w", err)
		}

		pool := x509.NewCertPool()
		if ok := pool.AppendCertsFromPEM(cert); !ok {
			return nil, fmt.Errorf("failed adding %s to certpool", config.CAPath)
		}

		state.certPool = pool
		state.caModTime = info.ModTime()

		if prev != nil && prev.certPool != nil && !prev.caModTime.Equal(state.caModTime) {
			state.epoch = prev.epoch + 1
		}
	}

	// a first build always starts at epoch 1 so sessions can never match a
	// zero-valued epoch left over from a decode failure.
	if state.epoch == 0 {
		state.epoch = 1
	}

	return state, nil
}

// errDraining is returned by ServeHTTP once Shutdown has been called.
var errDraining = errors.New("trauth is draining")

// Trauth is a Traefik plugin.
type Trauth struct {
	next   http.Handler
	name   string
	config *Config

	logger *log.Logger

	// state holds the active immutable runtimeState. Every request loads
	// it exactly once via Load, so a replacement is observed atomically and
	// no request can observe a partially rebuilt user database or CA pool.
	state atomic.Value // *runtimeState

	// inFlight tracks requests that have entered the authentication flow.
	// inflightMu makes the Add/Close pairing safe against a concurrent
	// Shutdown (WaitGroup.Add must not race WaitGroup.Wait).
	inflightMu sync.Mutex
	inFlight   sync.WaitGroup
	gate       chan struct{} // closed by Shutdown

	stopOnce  sync.Once
	stopWatch chan struct{}
	watchDone chan struct{}

	// now is indirected so tests can drive deterministic clocks.
	now func() time.Time
}

// active returns the current immutable runtime snapshot.
func (t *Trauth) active() *runtimeState {
	return t.state.Load().(*runtimeState)
}

// Gate returns the channel closed when shutdown begins. It lets embedders
// (and tests) wait until the plugin has entered the draining state.
func (t *Trauth) Gate() <-chan struct{} {
	return t.gate
}

// Reload rebuilds the runtime snapshot from the configuration's credential
// sources. On failure the previously active snapshot is kept untouched and
// the error is returned, so a bad file replacement can never lock everyone
// out or leave a half-built pool in service.
func (t *Trauth) Reload() error {
	next, err := buildState(t.config, t.active())
	if err != nil {
		return err
	}

	t.state.Store(next)
	t.logger.Printf("reloaded runtime state (epoch %d) for %s", next.epoch, t.config.Domain)
	return nil
}

// startWatcher polls UsersFile and CAPath for replacements and triggers a
// reload whenever a modification time changes. Explicit Reload calls remain
// available when polling is disabled.
func (t *Trauth) startWatcher() {

	interval := t.config.watchInterval
	if interval <= 0 {
		close(t.watchDone)
		return
	}

	go func() {
		defer close(t.watchDone)

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-t.stopWatch:
				return
			case <-ticker.C:
				if t.changed() {
					if err := t.Reload(); err != nil {
						t.logger.Printf("scheduled reload failed, keeping previous state: %s", err)
					}
				}
			}
		}
	}()
}

// changed reports whether either credential source has been replaced since
// the active snapshot was built.
func (t *Trauth) changed() bool {
	current := t.active()

	if t.config.UsersFile != "" {
		if info, err := os.Stat(t.config.UsersFile); err == nil &&
			!info.ModTime().Equal(current.usersModTime) {
			return true
		}
	}

	if t.config.CAPath != "" {
		if info, err := os.Stat(t.config.CAPath); err == nil &&
			!info.ModTime().Equal(current.caModTime) {
			return true
		}
	}

	return false
}

// Shutdown stops accepting new requests and waits for in-flight requests to
// complete. It returns once every in-flight request finished, the configured
// drain timeout elapsed, or the provided context expired — whichever comes
// first. It is safe to call multiple times and never panics.
func (t *Trauth) Shutdown(ctx context.Context) error {

	t.stopOnce.Do(func() {
		// Close the gate while holding the same mutex enter() uses for its
		// Add, so every successful Add is fully sequenced before the Wait
		// below: an enter() that observed the open gate has already added
		// and released the lock, while any later enter() observes the closed
		// gate and refuses. This rules out a positive Add racing Wait.
		t.inflightMu.Lock()
		close(t.gate)
		close(t.stopWatch)
		t.inflightMu.Unlock()
	})

	// stop the watcher first so it cannot race the drain.
	<-t.watchDone

	drain := t.config.drainTimeout
	if drain <= 0 {
		drain = defaultDrainTimeout
	}

	if ctx == nil {
		ctx = context.Background()
	}

	drainCtx, cancel := context.WithTimeout(ctx, drain)
	defer cancel()

	done := make(chan struct{})
	go func() {
		t.inFlight.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-drainCtx.Done():
		return fmt.Errorf("drain timed out after %s: %w", drain, drainCtx.Err())
	}
}

// enter is called at the start of request processing. It returns false when
// shutdown has already begun; such requests never enter the authentication
// flow. The returned release function must be invoked exactly once when the
// request leaves the flow.
func (t *Trauth) enter() (func(), bool) {
	t.inflightMu.Lock()
	select {
	case <-t.gate:
		t.inflightMu.Unlock()
		return nil, false
	default:
		t.inFlight.Add(1)
	}
	t.inflightMu.Unlock()

	var released atomic.Bool
	return func() {
		if released.CompareAndSwap(false, true) {
			t.inFlight.Done()
		}
	}, true
}
