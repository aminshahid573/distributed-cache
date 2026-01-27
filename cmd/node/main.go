// Package main is the entry point for the distributed cache node.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/aminshahid573/distributed-cache/internal/config"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("failed to load config: %w", err)
	}

	// Set up logger
	logger := setupLogger(cfg.Observability.LogLevel, cfg.Observability.LogFormat)
	slog.SetDefault(logger)

	logger.Info("starting distributed cache node",
		slog.String("node_id", cfg.Node.ID),
		slog.String("bind_addr", cfg.Node.BindAddr),
		slog.Int("grpc_port", cfg.API.GRPCPort),
		slog.Int("http_port", cfg.API.HTTPPort),
	)

	// Create context that cancels on shutdown signal
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle shutdown signals
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigCh
		logger.Info("received shutdown signal", slog.String("signal", sig.String()))
		cancel()
	}()

	// TODO: Initialize cache store
	// TODO: Initialize cluster membership
	// TODO: Initialize replication manager
	// TODO: Start gRPC server
	// TODO: Start HTTP server
	// TODO: Start metrics server

	logger.Info("distributed cache node started")

	// Wait for shutdown
	<-ctx.Done()

	logger.Info("shutting down distributed cache node")

	// TODO: Graceful shutdown sequence
	// 1. Stop accepting new connections
	// 2. Wait for in-flight requests
	// 3. Announce leaving cluster
	// 4. Drain replication queue
	// 5. Close connections

	logger.Info("distributed cache node stopped")

	return nil
}

func setupLogger(level, format string) *slog.Logger {
	var logLevel slog.Level
	switch level {
	case "debug":
		logLevel = slog.LevelDebug
	case "info":
		logLevel = slog.LevelInfo
	case "warn":
		logLevel = slog.LevelWarn
	case "error":
		logLevel = slog.LevelError
	default:
		logLevel = slog.LevelInfo
	}

	opts := &slog.HandlerOptions{
		Level: logLevel,
	}

	var handler slog.Handler
	if format == "json" {
		handler = slog.NewJSONHandler(os.Stdout, opts)
	} else {
		handler = slog.NewTextHandler(os.Stdout, opts)
	}

	return slog.New(handler)
}
