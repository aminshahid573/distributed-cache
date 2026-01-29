package transport

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/aminshahid573/distributed-cache/internal/cluster"
	"github.com/aminshahid573/distributed-cache/internal/replication"
	cachev1 "github.com/aminshahid573/distributed-cache/proto/cache/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Resolver resolves node IDs to addresses.
type Resolver interface {
	Resolve(nodeID string) (string, error)
}

// GRPCTransport implements all transport interfaces using gRPC.
type GRPCTransport struct {
	mu       sync.RWMutex
	conns    map[string]*grpc.ClientConn
	resolver Resolver
}

// NewGRPCTransport creates a new gRPC transport.
func NewGRPCTransport(resolver Resolver) *GRPCTransport {
	return &GRPCTransport{
		conns:    make(map[string]*grpc.ClientConn),
		resolver: resolver,
	}
}

// Close closes all connections.
func (t *GRPCTransport) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	for _, conn := range t.conns {
		conn.Close()
	}
	return nil
}

func (t *GRPCTransport) getConn(addr string) (*grpc.ClientConn, error) {
	t.mu.RLock()
	conn, ok := t.conns[addr]
	t.mu.RUnlock()

	if ok {
		return conn, nil
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	// Double check
	if conn, ok := t.conns[addr]; ok {
		return conn, nil
	}

	// Dial
	// TODO: Add TLS support
	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("failed to dial %s: %w", addr, err)
	}

	t.conns[addr] = conn
	return conn, nil
}

// --- cluster.Transport (Failure Detector) ---

func (t *GRPCTransport) Ping(ctx context.Context, addr string) error {
	conn, err := t.getConn(addr)
	if err != nil {
		return err
	}

	client := cachev1.NewInternalServiceClient(conn)
	_, err = client.Ping(ctx, &cachev1.PingRequest{
		Sequence: uint64(time.Now().UnixNano()),
	})
	return err
}

func (t *GRPCTransport) PingIndirect(ctx context.Context, intermediary, target string) error {
	conn, err := t.getConn(intermediary)
	if err != nil {
		return err
	}

	client := cachev1.NewInternalServiceClient(conn)
	resp, err := client.PingReq(ctx, &cachev1.PingReqRequest{
		TargetNode: target,
		Sequence:   uint64(time.Now().UnixNano()),
	})
	if err != nil {
		return err
	}

	if !resp.Ack {
		return fmt.Errorf("indirect ping failed")
	}
	return nil
}

// --- cluster.GossipTransport ---

func (t *GRPCTransport) SendGossip(ctx context.Context, addr string, messages []cluster.GossipMessage) error {
	conn, err := t.getConn(addr)
	if err != nil {
		return err
	}

	client := cachev1.NewInternalServiceClient(conn)

	pbMessages := make([]*cachev1.GossipMessage, len(messages))
	for i, msg := range messages {
		pbMessages[i] = &cachev1.GossipMessage{
			Type: int32(msg.Type),
			Member: &cachev1.NodeInfo{
				Id:       msg.Member.ID,
				Addr:     msg.Member.Addr,
				GrpcAddr: msg.Member.GRPCAddr,
				HttpAddr: msg.Member.HTTPAddr,
				State:    cachev1.NodeState(msg.Member.State),
				LastSeen: msg.Member.LastSeen.UnixNano(),
			},
			Incarnation: msg.Incarnation,
		}
	}

	_, err = client.Gossip(ctx, &cachev1.GossipRequest{
		Messages: pbMessages,
	})
	return err
}

func (t *GRPCTransport) PushPull(ctx context.Context, addr string, local []*cluster.Member) ([]*cluster.Member, error) {
	conn, err := t.getConn(addr)
	if err != nil {
		return nil, err
	}

	client := cachev1.NewInternalServiceClient(conn)

	pbMembers := make([]*cachev1.NodeInfo, len(local))
	for i, m := range local {
		pbMembers[i] = &cachev1.NodeInfo{
			Id:       m.ID,
			Addr:     m.Addr,
			GrpcAddr: m.GRPCAddr,
			HttpAddr: m.HTTPAddr,
			State:    cachev1.NodeState(m.State),
			LastSeen: m.LastSeen.UnixNano(),
		}
	}

	resp, err := client.MembershipSync(ctx, &cachev1.MembershipSyncRequest{
		Members: pbMembers,
	})
	if err != nil {
		return nil, err
	}

	remote := make([]*cluster.Member, len(resp.Members))
	for i, n := range resp.Members {
		remote[i] = &cluster.Member{
			ID:       n.Id,
			Addr:     n.Addr,
			GRPCAddr: n.GrpcAddr,
			HTTPAddr: n.HttpAddr,
			State:    cluster.NodeState(n.State),
			LastSeen: time.Unix(0, n.LastSeen),
		}
	}
	return remote, nil
}

func (t *GRPCTransport) Sync(ctx context.Context, addr string, keys []string) ([]replication.SyncItem, error) {
	conn, err := t.getConn(addr)
	if err != nil {
		return nil, err
	}

	client := cachev1.NewInternalServiceClient(conn)
	resp, err := client.Sync(ctx, &cachev1.SyncRequest{
		Keys: keys,
	})
	if err != nil {
		return nil, err
	}

	items := make([]replication.SyncItem, len(resp.Items))
	for i, item := range resp.Items {
		items[i] = replication.SyncItem{
			Key:     item.Key,
			Value:   item.Value,
			Version: item.Version,
			TTL:     time.Duration(item.TtlRemainingMs) * time.Millisecond,
		}
	}
	return items, nil
}

// --- cluster.JoinTransport ---

func (t *GRPCTransport) Join(ctx context.Context, seedAddr string, self *cluster.Member) ([]*cluster.Member, error) {
	conn, err := t.getConn(seedAddr)
	if err != nil {
		return nil, err
	}

	client := cachev1.NewClusterServiceClient(conn)
	resp, err := client.GetNodes(ctx, &cachev1.GetNodesRequest{IncludeDead: false})
	if err != nil {
		return nil, err
	}

	members := make([]*cluster.Member, 0, len(resp.Nodes))
	for _, n := range resp.Nodes {
		members = append(members, &cluster.Member{
			ID:       n.Id,
			Addr:     n.Addr,
			GRPCAddr: n.GrpcAddr,
			HTTPAddr: n.HttpAddr,
			State:    cluster.NodeState(n.State),
			// Incarnation?
		})
	}
	return members, nil
}

func (t *GRPCTransport) Leave(ctx context.Context, members []*cluster.Member) error {
	// Broadcast leave?
	return nil
}

// --- replication.Transport ---

func (t *GRPCTransport) Replicate(ctx context.Context, targetID string, event replication.ReplicationEvent) error {
	addr, err := t.resolver.Resolve(targetID)
	if err != nil {
		return fmt.Errorf("failed to resolve target %s: %w", targetID, err)
	}

	conn, err := t.getConn(addr)
	if err != nil {
		return err
	}

	client := cachev1.NewInternalServiceClient(conn)

	pbEvent := &cachev1.ReplicationEvent{
		Type:      cachev1.ReplicationEventType(event.Type),
		Key:       event.Key,
		Value:     event.Value,
		Version:   event.Version,
		TtlMs:     int64(event.TTL / time.Millisecond),
		Timestamp: event.Timestamp.UnixNano(),
	}

	_, err = client.Replicate(ctx, &cachev1.ReplicateRequest{
		Events: []*cachev1.ReplicationEvent{pbEvent},
	})
	return err
}

// --- node.PeerClient ---

func (t *GRPCTransport) Set(ctx context.Context, targetAddr string, key string, value []byte) error {
	conn, err := t.getConn(targetAddr)
	if err != nil {
		return err
	}

	client := cachev1.NewInternalServiceClient(conn)
	_, err = client.ForwardSet(ctx, &cachev1.ForwardSetRequest{
		Key:   key,
		Value: value,
	})
	return err
}

func (t *GRPCTransport) Get(ctx context.Context, targetAddr string, key string) ([]byte, error) {
	conn, err := t.getConn(targetAddr)
	if err != nil {
		return nil, err
	}

	client := cachev1.NewInternalServiceClient(conn)
	resp, err := client.ForwardGet(ctx, &cachev1.ForwardGetRequest{
		Key: key,
	})
	if err != nil {
		return nil, err
	}

	if !resp.Found {
		// Return error or nil? cache.Store returns bool found.
		// PeerClient returns error.
		// We can return special error or nil value.
		return nil, nil // Treat not found as nil value? Or use custom error?
	}

	return resp.Value, nil
}
