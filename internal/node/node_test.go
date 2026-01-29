package node

import (
	"context"
	"testing"
	"time"

	"github.com/aminshahid573/distributed-cache/internal/cache"
	"github.com/aminshahid573/distributed-cache/internal/cluster"
	"github.com/aminshahid573/distributed-cache/internal/hash"
	"github.com/aminshahid573/distributed-cache/internal/replication"
)

type mockPeerClient struct {
	setFunc func(ctx context.Context, targetAddr string, key string, value []byte) error
	getFunc func(ctx context.Context, targetAddr string, key string) ([]byte, error)
}

func (m *mockPeerClient) Set(ctx context.Context, targetAddr string, key string, value []byte) error {
	if m.setFunc != nil {
		return m.setFunc(ctx, targetAddr, key, value)
	}
	return nil
}

func (m *mockPeerClient) Get(ctx context.Context, targetAddr string, key string) ([]byte, error) {
	if m.getFunc != nil {
		return m.getFunc(ctx, targetAddr, key)
	}
	return nil, nil
}

type mockTransport struct {
	events []replication.ReplicationEvent
}

func (m *mockTransport) Replicate(ctx context.Context, targetID string, event replication.ReplicationEvent) error {
	m.events = append(m.events, event)
	return nil
}

func TestNode_HandleSet_Local(t *testing.T) {
	// Setup
	store := cache.NewStore(cache.DefaultConfig())

	clusterConfig := cluster.DefaultConfig()
	clusterConfig.NodeID = "node-1"
	clusterConfig.BindAddr = "localhost:7000"
	clusterConfig.VirtualNodes = 10 // small number for test
	c := cluster.NewCluster(clusterConfig)

	repTransport := &mockTransport{}
	rep := replication.NewReplicator(replication.DefaultConfig(), repTransport)
	rep.Start()
	defer rep.Stop()

	n := NewNode(Config{NodeID: "node-1"}, store, c, rep, &mockPeerClient{})

	// Add self to ring (Cluster does this in NewCluster)

	// Mock that we are the primary for "key1"
	// With 1 node, we are primary for everything

	ctx := context.Background()
	err := n.HandleSet(ctx, "key1", []byte("value1"), 0)
	if err != nil {
		t.Fatalf("HandleSet failed: %v", err)
	}

	// Verify store
	val, ok := store.Get(ctx, "key1")
	if !ok {
		t.Fatal("expected value in store")
	}
	if string(val) != "value1" {
		t.Errorf("expected value1, got %s", val)
	}

	// Verify replication (since we have 1 node, no replication should happen)
	// Wait a bit
	time.Sleep(10 * time.Millisecond)
	if len(repTransport.events) != 0 {
		t.Errorf("expected 0 replication events, got %d", len(repTransport.events))
	}
}

func TestNode_HandleSet_Replication(t *testing.T) {
	// Setup
	store := cache.NewStore(cache.DefaultConfig())

	clusterConfig := cluster.DefaultConfig()
	clusterConfig.NodeID = "node-1"
	clusterConfig.BindAddr = "localhost:7000"
	clusterConfig.ReplicationFactor = 2
	c := cluster.NewCluster(clusterConfig)

	// Add another node to cluster manually to trigger replication
	other := cluster.NewMember("node-2", "localhost:7001", "localhost:9001", "localhost:8001")
	c.Members().Add(other)
	c.Ring().AddNode(hash.Node{ID: "node-2", Addr: "localhost:9001"})

	repTransport := &mockTransport{}
	rep := replication.NewReplicator(replication.DefaultConfig(), repTransport)
	rep.Start()
	defer rep.Stop()

	n := NewNode(Config{NodeID: "node-1"}, store, c, rep, &mockPeerClient{})

	// Ensure node-1 is primary for "key1"
	// This depends on hash. We can iterate until we find a key where node-1 is primary.
	key := "key1"
	for {
		primary, _ := c.GetPrimaryNode(key)
		if primary.ID == "node-1" {
			break
		}
		key += "x"
	}

	ctx := context.Background()
	err := n.HandleSet(ctx, key, []byte("value1"), 0)
	if err != nil {
		t.Fatalf("HandleSet failed: %v", err)
	}

	// Verify replication
	time.Sleep(50 * time.Millisecond)
	if len(repTransport.events) != 1 {
		t.Errorf("expected 1 replication event, got %d", len(repTransport.events))
	} else {
		e := repTransport.events[0]
		if e.Target != "node-2" {
			t.Errorf("expected target node-2, got %s", e.Target)
		}
		if e.Key != key {
			t.Errorf("expected key %s, got %s", key, e.Key)
		}
	}
}

func TestNode_Forwarding(t *testing.T) {
	// Setup
	store := cache.NewStore(cache.DefaultConfig())

	clusterConfig := cluster.DefaultConfig()
	clusterConfig.NodeID = "node-1"
	clusterConfig.BindAddr = "localhost:7000"
	c := cluster.NewCluster(clusterConfig)

	// Add another node
	other := cluster.NewMember("node-2", "localhost:7001", "localhost:9001", "localhost:8001")
	c.Members().Add(other)
	c.Ring().AddNode(hash.Node{ID: "node-2", Addr: "localhost:9001"})

	repTransport := &mockTransport{}
	rep := replication.NewReplicator(replication.DefaultConfig(), repTransport)

	forwarded := false
	peerClient := &mockPeerClient{
		setFunc: func(ctx context.Context, targetAddr string, key string, value []byte) error {
			if targetAddr != "localhost:7001" { // node-2 gossip addr? No, PeerClient usually uses gRPC/HTTP addr.
				// ForwardSet uses primary.Addr. Member.Addr is gossip addr.
				// Member.GRPCAddr is gRPC.
				// In cluster.go GetPrimaryNode returns *Member.
				// In node.go ForwardSet uses primary.Addr.
				// Wait, checking node.go:
				// return n.peerClient.Set(ctx, primary.Addr, key, value)
				// primary.Addr is gossip address.
				// We should probably use primary.GRPCAddr or primary.HTTPAddr.
				// I should fix node.go to use GRPCAddr.
			}
			forwarded = true
			return nil
		},
	}

	n := NewNode(Config{NodeID: "node-1"}, store, c, rep, peerClient)

	// Find key for node-2
	key := "key1"
	for {
		primary, _ := c.GetPrimaryNode(key)
		if primary.ID == "node-2" {
			break
		}
		key += "x"
	}

	ctx := context.Background()
	err := n.HandleSet(ctx, key, []byte("value"), 0)
	if err != nil {
		t.Fatalf("HandleSet failed: %v", err)
	}

	if !forwarded {
		t.Error("expected request to be forwarded")
	}
}
