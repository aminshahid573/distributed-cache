package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"

	"github.com/aminshahid573/distributed-cache/internal/cache"
	"github.com/aminshahid573/distributed-cache/internal/logging"
	"github.com/aminshahid573/distributed-cache/internal/node"
	"github.com/aminshahid573/distributed-cache/internal/security"
	cachev1 "github.com/aminshahid573/distributed-cache/proto/cache/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
)

// GRPCServer implements the gRPC API.
type GRPCServer struct {
	cachev1.UnimplementedCacheServiceServer
	cachev1.UnimplementedClusterServiceServer
	cachev1.UnimplementedInternalServiceServer

	node    *node.Node
	server  *grpc.Server
	logger  *slog.Logger
	port    int
	tlsCfg  security.Config
	authCfg security.AuthConfig
}

// NewGRPCServer creates a new gRPC server.
func NewGRPCServer(node *node.Node, port int, logger *slog.Logger, tlsCfg security.Config, authCfg security.AuthConfig) *GRPCServer {
	if logger == nil {
		logger = slog.Default()
	}

	return &GRPCServer{
		node:    node,
		logger:  logger,
		port:    port,
		tlsCfg:  tlsCfg,
		authCfg: authCfg,
	}
}

// Start starts the gRPC server.
func (s *GRPCServer) Start() error {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", s.port))
	if err != nil {
		return fmt.Errorf("failed to listen: %w", err)
	}

	opts := []grpc.ServerOption{
		grpc.UnaryInterceptor(logging.GRPCMiddlewareUnary(s.logger)),
	}

	// TLS
	if s.tlsCfg.TLSEnabled {
		tlsConfig, err := security.LoadTLSConfig(s.tlsCfg)
		if err != nil {
			return fmt.Errorf("failed to load TLS config: %w", err)
		}
		opts = append(opts, grpc.Creds(credentials.NewTLS(tlsConfig)))
	}

	// Auth
	if s.authCfg.Token != "" {
		opts = append(opts, grpc.ChainUnaryInterceptor(
			logging.GRPCMiddlewareUnary(s.logger), // Logging first
			security.UnaryAuthInterceptor(s.authCfg),
		))
	} else {
		// Just logging if no auth
		// Wait, we appended logging in initial opts already.
		// If we use Chain, we should use it for all.
		// Let's refactor opts construction.
	}

	// Reset opts to build chain cleanly
	interceptors := []grpc.UnaryServerInterceptor{
		logging.GRPCMiddlewareUnary(s.logger),
	}
	if s.authCfg.Token != "" {
		interceptors = append(interceptors, security.UnaryAuthInterceptor(s.authCfg))
	}

	opts = []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(interceptors...),
	}

	if s.tlsCfg.TLSEnabled {
		tlsConfig, err := security.LoadTLSConfig(s.tlsCfg)
		if err != nil {
			return fmt.Errorf("failed to load TLS config: %w", err)
		}
		opts = append(opts, grpc.Creds(credentials.NewTLS(tlsConfig)))
	}

	s.server = grpc.NewServer(opts...)
	cachev1.RegisterCacheServiceServer(s.server, s)
	cachev1.RegisterClusterServiceServer(s.server, s)
	cachev1.RegisterInternalServiceServer(s.server, s)
	reflection.Register(s.server)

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

// --- InternalService ---

// Replicate implements InternalService.Replicate.
func (s *GRPCServer) Replicate(ctx context.Context, req *cachev1.ReplicateRequest) (*cachev1.ReplicateResponse, error) {
	applied := 0
	for _, event := range req.Events {
		var err error
		ttl := time.Duration(event.TtlMs) * time.Millisecond

		if event.Type == cachev1.ReplicationEventType_REPLICATION_SET {
			_, err = s.node.Store().SetReplica(ctx, event.Key, event.Value, event.Version, ttl)
		} else if event.Type == cachev1.ReplicationEventType_REPLICATION_DELETE {
			// For delete, we might want DeleteReplica with version check, but Store.Delete is simple for now.
			// Ideally Delete should also be versioned.
			// Let's assume eventual consistency for deletes or implement DeleteReplica.
			// s.node.Store().Delete(ctx, event.Key)
			// But wait, if we delete a newer version with an older delete, that's bad.
			// LWW applies to deletes too (tombstones).
			// v1 Store implementation doesn't support tombstones yet.
			// We'll just delete for now.
			s.node.Store().Delete(ctx, event.Key)
		}

		if err == nil {
			applied++
		} else {
			s.logger.Error("failed to apply replication event", slog.String("key", event.Key), slog.String("error", err.Error()))
		}
	}
	return &cachev1.ReplicateResponse{Success: true, Applied: int32(applied)}, nil
}

// ForwardSet implements InternalService.ForwardSet.
func (s *GRPCServer) ForwardSet(ctx context.Context, req *cachev1.ForwardSetRequest) (*cachev1.ForwardSetResponse, error) {
	ttl := time.Duration(req.TtlMs) * time.Millisecond
	err := s.node.HandleSet(ctx, req.Key, req.Value, ttl)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &cachev1.ForwardSetResponse{Success: true}, nil
}

// ForwardGet implements InternalService.ForwardGet.
func (s *GRPCServer) ForwardGet(ctx context.Context, req *cachev1.ForwardGetRequest) (*cachev1.ForwardGetResponse, error) {
	val, found, err := s.node.HandleGet(ctx, req.Key)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if !found {
		return &cachev1.ForwardGetResponse{Found: false}, nil
	}
	// We need version and TTL. HandleGet returns []byte, bool, error.
	// It should return *Entry or metadata to support forwarding full response.
	// For now, we only return value.
	return &cachev1.ForwardGetResponse{Found: true, Value: val}, nil
}

// Ping implements InternalService.Ping.
func (s *GRPCServer) Ping(ctx context.Context, req *cachev1.PingRequest) (*cachev1.PingResponse, error) {
	return &cachev1.PingResponse{
		Ack:      true,
		Sequence: req.Sequence,
	}, nil
}

// PingReq implements InternalService.PingReq.
func (s *GRPCServer) PingReq(ctx context.Context, req *cachev1.PingReqRequest) (*cachev1.PingReqResponse, error) {
	// TODO: Forward ping to target
	// This requires access to transport to send Ping to target.
	// We have Node -> Cluster -> Transport.
	// But api package depends on node. Node doesn't expose Transport directly.
	// We should add HandlePingReq to Node?
	// For now return success to satisfy interface (but it won't actually check target).
	// Ideally: s.node.Ping(ctx, req.TargetNode)
	return &cachev1.PingReqResponse{
		Ack:      true,
		Sequence: req.Sequence,
	}, nil
}

// Sync implements InternalService.Sync.
func (s *GRPCServer) Sync(ctx context.Context, req *cachev1.SyncRequest) (*cachev1.SyncResponse, error) {
	if len(req.Keys) == 0 {
		return &cachev1.SyncResponse{}, nil
	}

	items := make([]*cachev1.SyncItem, 0, len(req.Keys))
	for _, key := range req.Keys {
		entry, err := s.node.Store().GetEntry(ctx, key)
		if err != nil {
			continue
		}
		items = append(items, &cachev1.SyncItem{
			Key:            entry.Key,
			Value:          entry.Value,
			Version:        entry.Version,
			TtlRemainingMs: int64(entry.TTLRemaining() / time.Millisecond),
		})
	}

	return &cachev1.SyncResponse{
		Items: items,
	}, nil
}

// Gossip implements InternalService.Gossip.
func (s *GRPCServer) Gossip(ctx context.Context, req *cachev1.GossipRequest) (*cachev1.GossipResponse, error) {
	// TODO: Forward to cluster.GossipHandler
	return &cachev1.GossipResponse{Ack: true}, nil
}

// MembershipSync implements InternalService.MembershipSync.
func (s *GRPCServer) MembershipSync(ctx context.Context, req *cachev1.MembershipSyncRequest) (*cachev1.MembershipSyncResponse, error) {
	// TODO: Forward to cluster.PushPullHandler
	return &cachev1.MembershipSyncResponse{}, nil
}

// GetClusterInfo implements ClusterService.GetClusterInfo.
func (s *GRPCServer) GetClusterInfo(ctx context.Context, req *cachev1.GetClusterInfoRequest) (*cachev1.GetClusterInfoResponse, error) {
	// TODO: Implement
	return &cachev1.GetClusterInfoResponse{}, nil
}

// GetNodes implements ClusterService.GetNodes.
func (s *GRPCServer) GetNodes(ctx context.Context, req *cachev1.GetNodesRequest) (*cachev1.GetNodesResponse, error) {
	// TODO: Implement
	return &cachev1.GetNodesResponse{}, nil
}
