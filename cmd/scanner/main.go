package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/ilyxenc/rattle/internal/config"
	"github.com/ilyxenc/rattle/internal/database"
	"github.com/ilyxenc/rattle/internal/docker"
	"github.com/ilyxenc/rattle/internal/logger"
	"github.com/ilyxenc/rattle/internal/managers"
	"github.com/ilyxenc/rattle/internal/scanner"
	"github.com/ilyxenc/rattle/internal/telegram"
)

func main() {
	// Load environment configuration from .env or system
	config.Load()
	// Initialize the global logger
	logger.Init("./logs/rattle.log")
	defer logger.Log.Sync() // Flush logs on shutdown

	// Connect to database
	if err := database.Connect(); err != nil {
		logger.Log.Fatal("Failed to connect to database:", err)
	}
	// Run migrations
	if err := database.AutoMigrate(); err != nil {
		logger.Log.Fatal("Failed to migrate database:", err)
	}
	// Initialize data (chat IDs, patterns, exclusions)
	if err := database.Initialize(); err != nil {
		logger.Log.Fatal("Failed to initialize database data:", err)
	}

	// Chat IDs are the only manager still consumed by the scanner process;
	// filtering/mode/log rules now live in the scanner's atomic rule store.
	if err := managers.Chats.Reload(); err != nil {
		logger.Log.Fatal("Failed to load chat IDs:", err)
	}

	// Initialize Telegram client
	telegram.Init()

	// Log and notify that Rattle has started
	logger.Log.Infof("🚀 Rattle started in %s mode", config.Cfg.Env)
	telegram.Notify(telegram.Notification{
		Type: telegram.NotificationStartedRattle,
	})

	// Create context that cancels on interrupt or SIGTERM
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Create Docker client and log scan manager
	cli := docker.NewClient()
	manager := scanner.NewLogScanManager(ctx, cli)
	// Start scanning container logs in the background
	if err := manager.StartAll(); err != nil {
		logger.Log.Fatal("Failed to start log scanners:", err)
	}

	// Wait until shutdown signal is received
	<-ctx.Done()

	// Graceful shutdown: stop accepting new logs, drain in-flight decisions
	// (bounded to 5s) and never notify for stopped containers.
	manager.StopAll()

	// Log and notify that Rattle is shutting down
	logger.Log.Info("🛑 Shutting down Rattle")
	telegram.Notify(telegram.Notification{
		Type: telegram.NotificationShutDownRattle,
	})
}
