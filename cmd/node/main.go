// Package main is the entry point for the distributed cache node.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/aminshahid573/distributed-cache/internal/api"
	"github.com/aminshahid573/distributed-cache/internal/cache"
	"github.com/aminshahid573/distributed-cache/internal/cluster"
	"github.com/aminshahid573/distributed-cache/internal/config"
	"github.com/aminshahid573/distributed-cache/internal/health"
	"github.com/aminshahid573/distributed-cache/internal/node"
	"github.com/aminshahid573/distributed-cache/internal/replication"
	"github.com/aminshahid573/distributed-cache/internal/security"
	"github.com/aminshahid573/distributed-cache/internal/transport"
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

	// Initialize components

	// 1. Cache Store
	storeConfig := cache.DefaultConfig()
	// Parse memory limit from config string (e.g. "1GB")
	// For now, use a fixed value or parse if needed. cfg.Cache.MaxMemory is string.
	// We'll skip parsing for simplicity here, assuming valid or defaults.
	store := cache.NewStore(storeConfig)

	// 2. Cluster
	clusterConfig := cluster.DefaultConfig()
	clusterConfig.NodeID = cfg.Node.ID
	clusterConfig.BindAddr = cfg.Node.BindAddr
	clusterConfig.GRPCAddr = fmt.Sprintf(":%d", cfg.API.GRPCPort) // Assuming localhost or similar
	clusterConfig.HTTPAddr = fmt.Sprintf(":%d", cfg.API.HTTPPort)
	clusterConfig.Seeds = cfg.Cluster.Seeds
	clusterConfig.ReplicationFactor = cfg.Cluster.ReplicationFactor
	clusterConfig.Logger = logger

	c := cluster.NewCluster(clusterConfig)

	// 3. Transport
	trans := transport.NewGRPCTransport(c)
	c.SetTransports(trans, trans, trans)

	// 4. Replication
	repConfig := replication.DefaultConfig()
	repConfig.Logger = logger
	rep := replication.NewReplicator(repConfig, trans)

	// 5. Anti-Entropy Syncer
	syncTransport := trans
	peersFunc := func() []string {
		var peers []string
		for _, m := range c.Members().OtherMembers() {
			peers = append(peers, m.GRPCAddr)
		}
		return peers
	}
	syncer := replication.NewSyncer(repConfig, store, syncTransport, peersFunc, logger)

	// 6. Health Checker
	healthChecker := health.NewChecker(store, c, rep)

	// 7. Node Coordinator
	nodeConfig := node.Config{
		NodeID:            cfg.Node.ID,
		ReplicationFactor: cfg.Cluster.ReplicationFactor,
		Logger:            logger,
	}
	n := node.NewNode(nodeConfig, store, c, rep, trans)

	// 8. API Servers
	tlsConfig := security.Config{
		TLSEnabled: cfg.Security.TLSEnabled,
		CertFile:   cfg.Security.CertFile,
		KeyFile:    cfg.Security.KeyFile,
	}
	authConfig := security.AuthConfig{
		Token: cfg.Security.AuthToken,
	}

	grpcServer := api.NewGRPCServer(n, cfg.API.GRPCPort, logger, tlsConfig, authConfig)
	httpServer := api.NewHTTPServer(n, healthChecker, cfg.API.HTTPPort, logger)

	// Start services
	if err := n.Start(); err != nil {
		return fmt.Errorf("failed to start node: %w", err)
	}
	syncer.Start()

	if err := grpcServer.Start(); err != nil {
		return fmt.Errorf("failed to start gRPC server: %w", err)
	}

	if err := httpServer.Start(); err != nil {
		return fmt.Errorf("failed to start HTTP server: %w", err)
	}

	// Join cluster if seeds are provided
	if len(cfg.Cluster.Seeds) > 0 {
		go func() {
			// Retry loop for joining cluster
			for {
				// Wait a bit for servers to be up
				time.Sleep(2 * time.Second)

				if err := c.Join(cfg.Cluster.Seeds); err != nil {
					logger.Error("failed to join cluster, retrying...", slog.String("error", err.Error()))
					continue
				}
				logger.Info("successfully joined cluster")
				break
			}
		}()
	}

	logger.Info("distributed cache node started")

	// Wait for shutdown
	<-ctx.Done()

	logger.Info("shutting down distributed cache node")

	// Graceful shutdown sequence
	httpServer.Stop(context.Background())
	grpcServer.Stop()
	syncer.Stop()
	n.Stop()
	trans.Close()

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
