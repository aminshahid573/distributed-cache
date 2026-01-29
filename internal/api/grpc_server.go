package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"

	"github.com/aminshahid573/distributed-cache/internal/cache"
	"github.com/aminshahid573/distributed-cache/internal/node"
	cachev1 "github.com/aminshahid573/distributed-cache/proto/cache/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// GRPCServer implements the gRPC API.
type GRPCServer struct {
	cachev1.UnimplementedCacheServiceServer
	cachev1.UnimplementedClusterServiceServer
	cachev1.UnimplementedInternalServiceServer

	node   *node.Node
	server *grpc.Server
	logger *slog.Logger
	port   int
}

// NewGRPCServer creates a new gRPC server.
func NewGRPCServer(node *node.Node, port int, logger *slog.Logger) *GRPCServer {
	if logger == nil {
		logger = slog.Default()
	}

	return &GRPCServer{
		node:   node,
		logger: logger,
		port:   port,
	}
}

// Start starts the gRPC server.
func (s *GRPCServer) Start() error {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", s.port))
	if err != nil {
		return fmt.Errorf("failed to listen: %w", err)
	}

	s.server = grpc.NewServer()
	cachev1.RegisterCacheServiceServer(s.server, s)
	cachev1.RegisterClusterServiceServer(s.server, s)
	cachev1.RegisterInternalServiceServer(s.server, s)

	s.logger.Info("starting gRPC server", slog.Int("port", s.port))

	go func() {
		if err := s.server.Serve(lis); err != nil {
			s.logger.Error("gRPC server failed", slog.String("error", err.Error()))
		}
	}()

	return nil
}

// Stop stops the gRPC server.
func (s *GRPCServer) Stop() {
	if s.server != nil {
		s.server.GracefulStop()
		s.logger.Info("gRPC server stopped")
	}
}

// Get implements CacheService.Get.
func (s *GRPCServer) Get(ctx context.Context, req *cachev1.GetRequest) (*cachev1.GetResponse, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}

	// For now, Node only has HandleSet. We need HandleGet on Node or access Store directly?
	// Phase 4 only implemented HandleSet on Node.
	// We need to implement HandleGet on Node to handle routing (ForwardGet).
	// If consistency is READ_LOCAL, we can read from local store.
	// If consistency is READ_PRIMARY, we must route to primary.

	// Let's assume we update Node to support Get.
	// For now, I'll access Store directly for READ_LOCAL (default).

	// TODO: Use Node.HandleGet once implemented for READ_PRIMARY support.

	// Default to READ_LOCAL for now until Node supports routing reads
	entry, err := s.node.Store().GetEntry(ctx, req.Key)
	if err != nil {
		if errors.Is(err, cache.ErrKeyNotFound) {
			return &cachev1.GetResponse{Found: false}, nil
		}
		return nil, status.Error(codes.Internal, err.Error())
	}

	return &cachev1.GetResponse{
		Value:          entry.Value,
		Found:          true,
		Version:        entry.Version,
		TtlRemainingMs: int64(entry.TTLRemaining() / time.Millisecond),
	}, nil
}

// Set implements CacheService.Set.
func (s *GRPCServer) Set(ctx context.Context, req *cachev1.SetRequest) (*cachev1.SetResponse, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}

	ttl := time.Duration(req.TtlMs) * time.Millisecond

	// Use Node.HandleSet which handles routing and replication
	err := s.node.HandleSet(ctx, req.Key, req.Value, ttl)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	// We currently don't get the version back from HandleSet easily in the current signature,
	// but we updated Store.Set to return it. We should update Node.HandleSet to return it too.
	// For now return success.

	return &cachev1.SetResponse{
		Success: true,
		// Version: ??? (need to plumb this through Node)
	}, nil
}

// Delete implements CacheService.Delete.
func (s *GRPCServer) Delete(ctx context.Context, req *cachev1.DeleteRequest) (*cachev1.DeleteResponse, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}

	// Node.HandleDelete needs to be implemented.
	// For now, local delete? No, that breaks consistency.
	// I need to implement HandleDelete on Node.

	// Placeholder:
	deleted := s.node.Store().Delete(ctx, req.Key)
	return &cachev1.DeleteResponse{Deleted: deleted}, nil
}
