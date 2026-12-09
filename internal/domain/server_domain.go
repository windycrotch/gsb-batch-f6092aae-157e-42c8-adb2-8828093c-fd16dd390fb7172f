package domain

import (
	"game-server-selector/internal/models"
	"game-server-selector/internal/services"
	"game-server-selector/internal/storage"
	"time"

	"github.com/google/uuid"
)

type ServerDomain interface {
	CreateServer(req models.CreateServerRequest) (models.ServerModel, error)
	GetServer(ID string) (models.Server, error)
	UpdateServer(ID string, req models.UpdateServerRequest) (models.Server, error)
	DeleteServer(ID string) error
	ListServers() ([]models.Server, error)
	SearchServers(search []models.SearchRequest) ([]models.Server, error)
}

// storageHolder is implemented by the concrete service so the domain can wire
// configuration-driven expiry policy into the storage consistency boundary
// without changing the public ServerService interface.
type storageHolder interface {
	Storage() storage.Storage
}

type ttlProvider func() time.Duration

func (f ttlProvider) ServerTTL() time.Duration { return f() }

type serverDomain struct {
	serverService services.ServerService
	configService services.ConfigService
}

func NewServerDomain(s services.ServerService, c services.ConfigService) ServerDomain {
	d := &serverDomain{
		serverService: s,
		configService: c,
	}

	// Connect the operator-configured heartbeat threshold to the storage layer.
	// The provider is evaluated on every sweep/read, so the same
	// SERVER_DIRTY_SECONDS value governs list, search, update rejection and
	// the background janitor.
	if holder, ok := s.(storageHolder); ok {
		if configurable, ok := holder.Storage().(storage.TTLConfigurable); ok {
			cfg := c
			configurable.SetTTLProvider(ttlProvider(func() time.Duration {
				seconds := cfg.GetServerDirtySeconds()
				if seconds <= 0 {
					seconds = 60
				}
				return time.Duration(seconds) * time.Second
			}))
		}
	}

	return d
}

func (s *serverDomain) CreateServer(req models.CreateServerRequest) (models.ServerModel, error) {
	now := time.Now()
	server := models.ServerModel{
		ID:                 uuid.New().String(),
		Name:               req.Name,
		Port:               req.Port,
		IP:                 req.IP,
		CustomData:         req.CustomData,
		Capacity:           req.Capacity,
		CurrentPlayerCount: req.CurrentPlayerCount,
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	if err := s.serverService.CreateServer(server); err != nil {
		return models.ServerModel{}, err
	}
	return server, nil
}

func (s *serverDomain) GetServer(ID string) (models.Server, error) {
	serverModel, err := s.serverService.GetServer(ID)
	if err != nil {
		return models.Server{}, err
	}
	return serverModel.ToServer(), nil
}

// UpdateServer applies a heartbeat update to an existing live room. The
// storage layer re-validates existence and expiry atomically; an expired or
// unknown ID is rejected (and an expired room is purged) instead of being
// silently recreated.
func (s *serverDomain) UpdateServer(ID string, req models.UpdateServerRequest) (models.Server, error) {
	server, err := s.serverService.GetServer(ID)
	if err != nil {
		return models.Server{}, err
	}
	server.Name = req.Name
	server.Port = req.Port
	server.IP = req.IP
	server.CustomData = req.CustomData
	server.Capacity = req.Capacity
	server.UpdatedAt = time.Now()
	server.CurrentPlayerCount = req.CurrentPlayerCount
	if err := s.serverService.UpdateServer(ID, server); err != nil {
		return models.Server{}, err
	}
	return server.ToServer(), nil
}

func (s *serverDomain) DeleteServer(ID string) error {
	return s.serverService.DeleteServer(ID)
}

func (s *serverDomain) ListServers() ([]models.Server, error) {
	serverModelList, err := s.serverService.ListServers()
	if err != nil {
		return nil, err
	}
	serverList := make([]models.Server, 0, len(serverModelList))
	for _, serverModel := range serverModelList {
		serverList = append(serverList, serverModel.ToServer())
	}
	return serverList, nil
}

func (s *serverDomain) SearchServers(search []models.SearchRequest) ([]models.Server, error) {
	serverModelList, err := s.serverService.SearchServers(search)
	if err != nil {
		return nil, err
	}
	serverList := make([]models.Server, 0, len(serverModelList))
	for _, serverModel := range serverModelList {
		serverList = append(serverList, serverModel.ToServer())
	}
	return serverList, nil
}
