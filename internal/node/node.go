package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/aminshahid573/distributed-cache/internal/cache"
	"github.com/aminshahid573/distributed-cache/internal/cluster"
	"github.com/aminshahid573/distributed-cache/internal/replication"
)

var (
	ErrForwardFailed = errors.New("failed to forward request")
)

// Config holds node configuration.
type Config struct {
	NodeID            string
	ReplicationFactor int
	Logger            *slog.Logger
}

// PeerClient defines the interface for communicating with other nodes.
type PeerClient interface {
	Set(ctx context.Context, targetAddr string, key string, value []byte) error
	Get(ctx context.Context, targetAddr string, key string) ([]byte, error)
}

// Node represents a cache node.
type Node struct {
	config     Config
	store      *cache.Store
	cluster    *cluster.Cluster
	replicator *replication.Replicator
	peerClient PeerClient
	logger     *slog.Logger

	// Lamport clock for versioning
	clock atomic.Uint64
}

// NewNode creates a new node.
func NewNode(config Config, store *cache.Store, cluster *cluster.Cluster, replicator *replication.Replicator, peerClient PeerClient) *Node {
	if config.Logger == nil {
		config.Logger = slog.Default()
	}

	return &Node{
		config:     config,
		store:      store,
		cluster:    cluster,
		replicator: replicator,
		peerClient: peerClient,
		logger:     config.Logger,
	}
}

// Start starts the node services.
func (n *Node) Start() error {
	if err := n.cluster.Start(); err != nil {
		return fmt.Errorf("failed to start cluster: %w", err)
	}
	n.replicator.Start()
	return nil
}

// Stop stops the node services.
func (n *Node) Stop() error {
	n.replicator.Stop()
	if err := n.cluster.Stop(); err != nil {
		return fmt.Errorf("failed to stop cluster: %w", err)
	}
	if err := n.store.Close(); err != nil {
		return fmt.Errorf("failed to close store: %w", err)
	}
	return nil
}

// Store returns the underlying cache store.
func (n *Node) Store() *cache.Store {
	return n.store
}

// HandleGet handles a GET request.
func (n *Node) HandleGet(ctx context.Context, key string) ([]byte, bool, error) {
	// For READ_LOCAL (default for now), just read from store
	// Note: We might want to support READ_PRIMARY later
	val, found := n.store.Get(ctx, key)
	return val, found, nil
}

// HandleDelete handles a DELETE request.
func (n *Node) HandleDelete(ctx context.Context, key string) (bool, error) {
	// 1. Determine primary node
	primary, ok := n.cluster.GetPrimaryNode(key)
	if !ok {
		return false, errors.New("no primary node found")
	}

	// 2. If not local, forward to primary (Not implemented for Delete yet)
	if primary.ID != n.config.NodeID {
		// TODO: Implement forwarding for Delete
		// For now, return error or try local delete?
		// Returning error is safer to maintain consistency
		return false, errors.New("forwarding delete not implemented")
	}

	// 3. Delete locally
	deleted := n.store.Delete(ctx, key)

	// 4. Replicate delete
	nodes := n.cluster.GetNodes(key)
	for _, replica := range nodes {
		if replica.ID == n.config.NodeID {
			continue
		}

		n.replicator.Queue(replication.ReplicationEvent{
			Type:      replication.EventDelete,
			Key:       key,
			Target:    replica.ID,
			Timestamp: time.Now(),
		})
	}

	return deleted, nil
}

// HandleSet handles a SET request.
func (n *Node) HandleSet(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	// 1. Determine primary node
	primary, ok := n.cluster.GetPrimaryNode(key)
	if !ok {
		return errors.New("no primary node found")
	}

	// 2. If not local, forward to primary
	if primary.ID != n.config.NodeID {
		return n.forwardSet(ctx, primary, key, value)
	}

	// 3. We are primary
	// We rely on the Store to generate the version (or we could pass one if Store supported it)

	// 4. Write locally
	version, err := n.store.Set(ctx, key, value, ttl)
	if err != nil {
		return err
	}

	// 5. Replicate
	// Ideally Set should return the version.
	// My Store.Set returns error only.
	// I should update Store.Set to return metadata?

	// Let's rely on the Replicator to propagate the change.
	// But we need to send the version to replicas so they can apply LWW.

	// For this phase, I'll update Store to return the version or allow setting it.

	// 5. Replicate
	nodes := n.cluster.GetNodes(key)
	for _, replica := range nodes {
		if replica.ID == n.config.NodeID {
			continue
		}

		// Queue replication event
		n.replicator.Queue(replication.ReplicationEvent{
			Type:      replication.EventSet,
			Key:       key,
			Value:     value,
			Version:   version, // We need to ensure this matches what's in the store
			Target:    replica.ID,
			Timestamp: time.Now(),
		})
	}

	return nil
}

// forwardSet forwards a SET request to the primary node.
func (n *Node) forwardSet(ctx context.Context, primary *cluster.Member, key string, value []byte) error {
	n.logger.Debug("forwarding set to primary",
		slog.String("key", key),
		slog.String("primary", primary.ID),
	)

	if n.peerClient == nil {
		return errors.New("peer client not initialized")
	}

	return n.peerClient.Set(ctx, primary.Addr, key, value)
}

// nextVersion generates a new version (Lamport clock).
func (n *Node) nextVersion() uint64 {
	return n.clock.Add(1)
}
