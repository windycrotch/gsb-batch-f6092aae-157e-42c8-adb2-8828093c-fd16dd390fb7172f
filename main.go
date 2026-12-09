package main

import (
	"context"
	"game-server-selector/internal/domain"
	serverhttp "game-server-selector/internal/server/http"
	"game-server-selector/internal/services"
	"game-server-selector/internal/storage"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// shutdownBudget mirrors serverhttp.ShutdownBudget and bounds the whole
// signal -> drain -> exit sequence to the contract's 5s limit.
const shutdownBudget = 5 * time.Second

func main() {
	configService := services.NewConfigService()

	inMemoryStorage := storage.NewInMemoryStorage()
	if store, ok := inMemoryStorage.(*storage.InMemoryStorage); ok {
		// Proactive expiry cleanup keeps the directory and count converged
		// even between read traffic; read paths also purge atomically.
		store.StartJanitor(time.Second)
	}

	metricService := services.NewMetricService()
	metricService.Register()

	serverService := services.NewServerService(inMemoryStorage, metricService)
	serverDomain := domain.NewServerDomain(serverService, configService)

	if configService.IsPrometheusEnabled() {
		handler := metricService.Handler()
		http.Handle("/metrics", handler)
		go func() {
			if err := http.ListenAndServe(configService.GetPrometheusPort(), nil); err != nil && err != http.ErrServerClosed {
				log.Printf("prometheus metrics server stopped: %v", err)
			}
		}()
	}

	fiberServer := serverhttp.NewFiberServer(serverDomain, configService, metricService)

	serverErr := make(chan error, 1)
	go func() {
		log.Printf("game-server-selector listening on %s", configService.GetHttpPort())
		serverErr <- fiberServer.Start()
	}()

	stopSignal := make(chan os.Signal, 1)
	signal.Notify(stopSignal, os.Interrupt, syscall.SIGTERM)

	select {
	case err := <-serverErr:
		if err != nil {
			log.Fatalf("HTTP server failed: %v", err)
		}
	case sig := <-stopSignal:
		log.Printf("received shutdown signal %s; draining in-flight requests (budget %s)", sig, shutdownBudget)

		ctx, cancel := context.WithTimeout(context.Background(), shutdownBudget)
		defer cancel()

		shutdownDone := make(chan error, 1)
		go func() {
			shutdownDone <- fiberServer.StopWithContext(ctx)
		}()

		select {
		case err := <-shutdownDone:
			if err != nil {
				log.Printf("graceful shutdown returned error: %v", err)
			}
		case <-ctx.Done():
			log.Printf("shutdown budget exhausted; forcing process exit")
		}

		if store, ok := inMemoryStorage.(*storage.InMemoryStorage); ok {
			store.Close()
		}
		log.Println("game-server-selector exited cleanly")
		os.Exit(0)
	}
}
