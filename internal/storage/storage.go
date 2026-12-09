package storage

import (
	"errors"
	"time"

	"game-server-selector/internal/models"
)

// ErrNotFound is returned when a referenced room does not exist.
var ErrNotFound = errors.New("not found")

// ErrExpired is returned when a referenced room has passed its heartbeat
// expiry threshold. The expired entry is removed atomically together with the
// rejection, so callers can never observe or revive it through an update.
var ErrExpired = errors.New("server heartbeat expired")

// CountReporter receives directory cardinality transitions. The production
// MetricService implements it; calls are issued from inside the storage
// critical section exactly once per actual map insertion/removal.
type CountReporter interface {
	IncServerCount()
	DecServerCount()
}

// TTLProvider supplies the current heartbeat expiry threshold. It is evaluated
// on every expiry sweep so configuration changes (and test environment
// variables) take effect without rebuilding the store.
type TTLProvider interface {
	ServerTTL() time.Duration
}

// TTLConfigurable is implemented by the concrete in-memory store to allow the
// composition root / domain layer to inject the configured threshold.
type TTLConfigurable interface {
	SetTTL(d time.Duration)
	SetTTLProvider(provider TTLProvider)
}

type Storage interface {
	Add(server models.ServerModel) error
	Get(key string) (models.ServerModel, error)
	Update(key string, server models.ServerModel) error
	Delete(key string) error
	List() ([]models.ServerModel, error)
	Search(req []models.SearchRequest) ([]models.ServerModel, error)
}
