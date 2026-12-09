package storage

import (
	"fmt"
	"game-server-selector/internal/models"
	"game-server-selector/internal/pkg/search"
	"os"
	"strconv"
	"sync"
	"time"
)

// defaultDirtySeconds matches services.ConfigService's SERVER_DIRTY_SECONDS
// fallback. The threshold can be overridden per store via SetTTL/SetTTLProvider
// and is otherwise read live from the SERVER_DIRTY_SECONDS environment variable.
const defaultDirtySeconds = 60

// InMemoryStorage is the single consistency boundary for the room directory.
//
// Every read applies the expiry decision while holding the write lock and
// purges expired entries in the same critical section in which the visible
// snapshot is built. Cardinality reporting happens on the same transition, so
// the directory map and the server count can never diverge because of a
// read/cleanup race. Updates re-check existence and expiry under the lock and
// refuse expired/missing rooms instead of recreating them.
type InMemoryStorage struct {
	mu       sync.RWMutex
	servers  map[string]models.ServerModel
	search   search.SearchService
	reporter CountReporter
	ttl      func() time.Duration

	janitorOnce sync.Once
	closeOnce   sync.Once
	stopCh      chan struct{}
}

func NewInMemoryStorage() Storage {
	return &InMemoryStorage{
		servers: map[string]models.ServerModel{},
		search:  search.NewSearchService(),
		ttl:     envTTL,
	}
}

// NewInMemoryStorageWithTTL creates a store with a fixed expiry threshold.
// It is primarily intended for deterministic tests and local tooling.
func NewInMemoryStorageWithTTL(ttl time.Duration) *InMemoryStorage {
	s := NewInMemoryStorage().(*InMemoryStorage)
	s.SetTTL(ttl)
	return s
}

func envTTL() time.Duration {
	if raw := os.Getenv("SERVER_DIRTY_SECONDS"); raw != "" {
		if seconds, err := strconv.Atoi(raw); err == nil && seconds > 0 {
			return time.Duration(seconds) * time.Second
		}
	}
	return defaultDirtySeconds * time.Second
}

// SetTTL replaces the expiry threshold with a fixed duration.
func (s *InMemoryStorage) SetTTL(d time.Duration) {
	if d <= 0 {
		d = defaultDirtySeconds * time.Second
	}
	s.mu.Lock()
	s.ttl = func() time.Duration { return d }
	s.mu.Unlock()
}

// SetTTLProvider wires a dynamic threshold source (e.g. ConfigService). The
// provider is invoked on every sweep, so configuration changes apply live.
func (s *InMemoryStorage) SetTTLProvider(provider TTLProvider) {
	if provider == nil {
		return
	}
	s.mu.Lock()
	s.ttl = provider.ServerTTL
	s.mu.Unlock()
}

// SetCountReporter wires the external server-count gauge.
func (s *InMemoryStorage) SetCountReporter(reporter CountReporter) {
	if reporter == nil {
		return
	}
	s.mu.Lock()
	s.reporter = reporter
	s.mu.Unlock()
}

// Count returns the authoritative number of live rooms after sweeping expired
// entries. It is the reference value any external count must converge to.
func (s *InMemoryStorage) Count() int {
	s.SweepExpired(time.Now())
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.servers)
}

// StartJanitor launches a background sweeper that periodically removes expired
// rooms and reconciles the count even when no read traffic arrives.
func (s *InMemoryStorage) StartJanitor(interval time.Duration) {
	if interval <= 0 {
		interval = time.Second
	}
	s.janitorOnce.Do(func() {
		s.mu.Lock()
		s.stopCh = make(chan struct{})
		stop := s.stopCh
		s.mu.Unlock()

		go func() {
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-stop:
					return
				case <-ticker.C:
					s.SweepExpired(time.Now())
				}
			}
		}()
	})
}

// Close stops the background janitor. It is safe to call multiple times.
func (s *InMemoryStorage) Close() {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		stop := s.stopCh
		s.mu.Unlock()
		if stop != nil {
			close(stop)
		}
	})
}

func (s *InMemoryStorage) currentTTL() time.Duration {
	s.mu.RLock()
	ttl := s.ttl
	s.mu.RUnlock()
	if ttl == nil {
		return defaultDirtySeconds * time.Second
	}
	d := ttl()
	if d <= 0 {
		return defaultDirtySeconds * time.Second
	}
	return d
}

// isExpired reports whether the heartbeat timestamp is at or past the expiry
// boundary for the given threshold instant.
func isExpired(updatedAt time.Time, threshold time.Time) bool {
	return !updatedAt.After(threshold)
}

// removeLocked deletes a key and reports the cardinality decrease exactly when
// an entry was actually removed. Caller must hold s.mu for writing.
func (s *InMemoryStorage) removeLocked(key string) bool {
	if _, ok := s.servers[key]; !ok {
		return false
	}
	delete(s.servers, key)
	if s.reporter != nil {
		s.reporter.DecServerCount()
	}
	return true
}

// putLocked inserts or replaces an entry, reporting a cardinality increase
// only when a new key is introduced. Caller must hold s.mu for writing.
func (s *InMemoryStorage) putLocked(server models.ServerModel) {
	if _, existed := s.servers[server.ID]; !existed {
		s.servers[server.ID] = server
		if s.reporter != nil {
			s.reporter.IncServerCount()
		}
		return
	}
	s.servers[server.ID] = server
}

// SweepExpired removes every expired room in a single locked critical section
// and returns the IDs that were purged.
func (s *InMemoryStorage) SweepExpired(now time.Time) []string {
	ttl := s.currentTTL()
	threshold := now.Add(-ttl)

	s.mu.Lock()
	defer s.mu.Unlock()

	removed := make([]string, 0)
	for id, server := range s.servers {
		if isExpired(server.UpdatedAt, threshold) {
			if s.removeLocked(id) {
				removed = append(removed, id)
			}
		}
	}
	return removed
}

func (s *InMemoryStorage) Get(key string) (models.ServerModel, error) {
	now := time.Now()
	threshold := now.Add(-s.currentTTL())

	s.mu.Lock()
	defer s.mu.Unlock()

	server, ok := s.servers[key]
	if !ok {
		return models.ServerModel{}, ErrNotFound
	}
	if isExpired(server.UpdatedAt, threshold) {
		s.removeLocked(key)
		return models.ServerModel{}, fmt.Errorf("%w: %s", ErrExpired, key)
	}
	return server, nil
}

// Update atomically validates the room before writing. A missing room returns
// ErrNotFound; an expired room is purged and returns ErrExpired. Neither case
// creates an entry, so a concurrent stale update can never resurrect a room.
func (s *InMemoryStorage) Update(key string, server models.ServerModel) error {
	now := time.Now()
	threshold := now.Add(-s.currentTTL())

	s.mu.Lock()
	defer s.mu.Unlock()

	existing, ok := s.servers[key]
	if !ok {
		return fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	if isExpired(existing.UpdatedAt, threshold) {
		s.removeLocked(key)
		return fmt.Errorf("%w: %s", ErrExpired, key)
	}

	// The key is the identity anchor; preserve creation metadata when the
	// caller supplied a zero value.
	server.ID = key
	if server.CreatedAt.IsZero() {
		server.CreatedAt = existing.CreatedAt
	}
	s.servers[key] = server
	return nil
}

// Delete is idempotent: deleting an absent key is a no-op and never touches the
// count. The count decrease is reported only for an actual removal.
func (s *InMemoryStorage) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removeLocked(key)
	return nil
}

// List returns all live rooms. Expired rooms are purged inside the same lock
// that protects the snapshot, so the returned slice can never contain a room
// past its expiry threshold and the count falls back synchronously.
func (s *InMemoryStorage) List() ([]models.ServerModel, error) {
	now := time.Now()
	threshold := now.Add(-s.currentTTL())

	s.mu.Lock()
	defer s.mu.Unlock()

	servers := make([]models.ServerModel, 0, len(s.servers))
	for id, server := range s.servers {
		if isExpired(server.UpdatedAt, threshold) {
			s.removeLocked(id)
			continue
		}
		servers = append(servers, server)
	}
	return servers, nil
}

// Search applies the custom-field predicates over the live directory. Expired
// rooms are purged first (under the same lock); a predicate evaluation error
// for one room (unknown field or incompatible type) means that room does not
// match and is skipped, preserving the original search semantics.
func (s *InMemoryStorage) Search(req []models.SearchRequest) ([]models.ServerModel, error) {
	now := time.Now()
	threshold := now.Add(-s.currentTTL())

	s.mu.Lock()
	defer s.mu.Unlock()

	servers := make([]models.ServerModel, 0, len(s.servers))
	for id, server := range s.servers {
		if isExpired(server.UpdatedAt, threshold) {
			s.removeLocked(id)
			continue
		}
		ok, err := s.search.SearchOne(req, server.ToServer())
		if err != nil {
			continue
		}
		if ok {
			servers = append(servers, server)
		}
	}
	return servers, nil
}

func (s *InMemoryStorage) Add(server models.ServerModel) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.putLocked(server)
	return nil
}
