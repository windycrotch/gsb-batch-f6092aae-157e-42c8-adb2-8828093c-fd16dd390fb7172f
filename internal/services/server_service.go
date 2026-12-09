package services

import (
	"game-server-selector/internal/models"
	"game-server-selector/internal/storage"
)

type ServerService interface {
	GetServer(ID string) (models.ServerModel, error)
	UpdateServer(ID string, server models.ServerModel) error
	DeleteServer(ID string) error
	ListServers() ([]models.ServerModel, error)
	SearchServers(search []models.SearchRequest) ([]models.ServerModel, error)
	CreateServer(server models.ServerModel) error
}

type serverService struct {
	storage       storage.Storage
	metricService MetricService
}

func NewServerService(s storage.Storage, m MetricService) ServerService {
	svc := &serverService{
		storage:       s,
		metricService: m,
	}
	// The in-memory store performs cardinality accounting inside the same
	// critical section as the directory mutation. Wiring the metric gauge here
	// keeps the Prometheus count exactly aligned with the map for every
	// create / update-rejection / delete / expiry purge transition.
	if store, ok := s.(*storage.InMemoryStorage); ok {
		store.SetCountReporter(m)
	}
	return svc
}

// Storage exposes the underlying directory for composition wiring (TTL
// provider etc.). It is part of the concrete service's optional interface.
func (s *serverService) Storage() storage.Storage {
	return s.storage
}

func (s *serverService) GetServer(ID string) (models.ServerModel, error) {
	return s.storage.Get(ID)
}

func (s *serverService) UpdateServer(ID string, server models.ServerModel) error {
	return s.storage.Update(ID, server)
}

func (s *serverService) DeleteServer(ID string) error {
	// Count reconciliation happens inside storage.Delete: the gauge is
	// decremented only when an existing entry is actually removed, so
	// concurrent or repeated deletes can never drive the count negative.
	return s.storage.Delete(ID)
}

func (s *serverService) ListServers() ([]models.ServerModel, error) {
	return s.storage.List()
}

func (s *serverService) SearchServers(search []models.SearchRequest) ([]models.ServerModel, error) {
	return s.storage.Search(search)
}

func (s *serverService) CreateServer(server models.ServerModel) error {
	// The gauge is incremented inside storage.Add only for a genuinely new
	// key, atomically with the directory insertion.
	return s.storage.Add(server)
}
