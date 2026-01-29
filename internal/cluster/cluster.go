package cluster

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aminshahid573/distributed-cache/internal/hash"
)

// Errors
var (
	ErrClusterClosed = errors.New("cluster is closed")
	ErrNoSeeds       = errors.New("no seed nodes provided")
	ErrJoinFailed    = errors.New("failed to join cluster")
)

// Config holds cluster configuration.
type Config struct {
	// Node identity
	NodeID   string
	BindAddr string // gossip bind address
	GRPCAddr string
	HTTPAddr string

	// Seeds are the initial nodes to contact for joining.
	Seeds []string

	// ReplicationFactor for the hash ring.
	ReplicationFactor int

	// Failure detection
	ProbeInterval time.Duration
	ProbeTimeout  time.Duration
	SuspicionMult int

	// Gossip
	GossipInterval   time.Duration
	GossipNodes      int
	PushPullInterval time.Duration

	// Virtual nodes for hash ring
	VirtualNodes int

	// Logger
	Logger *slog.Logger
}

// DefaultConfig returns a default cluster configuration.
func DefaultConfig() Config {
	return Config{
		ReplicationFactor: 2,
		ProbeInterval:     1 * time.Second,
		ProbeTimeout:      500 * time.Millisecond,
		SuspicionMult:     4,
		GossipInterval:    200 * time.Millisecond,
		GossipNodes:       3,
		PushPullInterval:  30 * time.Second,
		VirtualNodes:      150,
	}
}

// JoinTransport defines the transport for joining the cluster.
type JoinTransport interface {
	// Join contacts a seed node and retrieves the member list.
	Join(ctx context.Context, seedAddr string, self *Member) ([]*Member, error)
	// Leave notifies the cluster that this node is leaving.
	Leave(ctx context.Context, members []*Member) error
}

// Cluster manages cluster membership and the hash ring.
type Cluster struct {
	config  Config
	local   *Member
	members *MemberList
	ring    *hash.Ring

	detector *FailureDetector
	gossiper *Gossiper

	// Transports
	failureTransport Transport
	gossipTransport  GossipTransport
	joinTransport    JoinTransport

	// Lifecycle
	mu      sync.RWMutex
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	running atomic.Bool
	logger  *slog.Logger
}

// NewCluster creates a new cluster instance.
func NewCluster(config Config) *Cluster {
	if config.Logger == nil {
		config.Logger = slog.Default()
	}

	// Create local member
	local := NewMember(config.NodeID, config.BindAddr, config.GRPCAddr, config.HTTPAddr)

	// Create member list
	members := NewMemberList(local, config.Logger)

	// Create hash ring
	ring := hash.NewRing(config.VirtualNodes)
	ring.AddNode(hash.Node{ID: local.ID, Addr: local.GRPCAddr})

	ctx, cancel := context.WithCancel(context.Background())

	c := &Cluster{
		config:  config,
		local:   local,
		members: members,
		ring:    ring,
		ctx:     ctx,
		cancel:  cancel,
		logger:  config.Logger,
	}

	return c
}

// SetTransports sets the transport implementations.
func (c *Cluster) SetTransports(failure Transport, gossip GossipTransport, join JoinTransport) {
	c.failureTransport = failure
	c.gossipTransport = gossip
	c.joinTransport = join
}

// Start starts the cluster services.
func (c *Cluster) Start() error {
	if c.running.Swap(true) {
		return nil // already running
	}

	// Create failure detector
	detectorConfig := DetectorConfig{
		ProbeInterval:  c.config.ProbeInterval,
		ProbeTimeout:   c.config.ProbeTimeout,
		IndirectChecks: 3,
		SuspicionMult:  c.config.SuspicionMult,
	}
	c.detector = NewFailureDetector(detectorConfig, c.members, c.failureTransport, c.logger)

	// Create gossiper
	gossipConfig := GossipConfig{
		GossipInterval:   c.config.GossipInterval,
		GossipNodes:      c.config.GossipNodes,
		PushPullInterval: c.config.PushPullInterval,
	}
	c.gossiper = NewGossiper(gossipConfig, c.members, c.gossipTransport, c.logger)

	// Start services
	c.detector.Start()
	c.gossiper.Start()

	// Start ring updater
	c.wg.Add(1)
	go c.ringUpdater()

	c.logger.Info("cluster started",
		slog.String("node_id", c.local.ID),
		slog.String("bind_addr", c.config.BindAddr),
	)

	return nil
}

// Join joins an existing cluster using seed nodes.
func (c *Cluster) Join(seeds []string) error {
	if len(seeds) == 0 {
		return ErrNoSeeds
	}

	c.logger.Info("joining cluster",
		slog.Any("seeds", seeds),
	)

	var lastErr error
	for _, seed := range seeds {
		if seed == c.config.BindAddr {
			continue // skip self
		}

		ctx, cancel := context.WithTimeout(c.ctx, 5*time.Second)
		members, err := c.joinTransport.Join(ctx, seed, c.local)
		cancel()

		if err != nil {
			c.logger.Debug("failed to join via seed",
				slog.String("seed", seed),
				slog.String("error", err.Error()),
			)
			lastErr = err
			continue
		}

		// Successfully joined
		c.logger.Info("joined cluster via seed",
			slog.String("seed", seed),
			slog.Int("members", len(members)),
		)

		// Merge received members
		c.members.Merge(members)

		// Update ring with new members
		for _, m := range members {
			if m.GetState() == StateAlive {
				c.ring.AddNode(hash.Node{ID: m.ID, Addr: m.GRPCAddr})
			}
		}

		return nil
	}

	if lastErr != nil {
		return fmt.Errorf("%w: %v", ErrJoinFailed, lastErr)
	}
	return ErrJoinFailed
}

// Leave gracefully leaves the cluster.
func (c *Cluster) Leave() error {
	c.logger.Info("leaving cluster")

	// Mark self as leaving
	c.local.SetState(StateLeft)

	// Notify other members
	if c.joinTransport != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		others := c.members.OtherMembers()
		if err := c.joinTransport.Leave(ctx, others); err != nil {
			c.logger.Warn("error notifying cluster of leave",
				slog.String("error", err.Error()),
			)
		}
	}

	// Broadcast leave via gossip
	if c.gossiper != nil {
		c.gossiper.Broadcast(GossipMessage{
			Type:        GossipLeft,
			Member:      c.local.Clone(),
			Incarnation: c.local.Incarnation,
		})

		// Wait a bit for gossip to propagate
		time.Sleep(500 * time.Millisecond)
	}

	return nil
}

// Stop stops the cluster services.
func (c *Cluster) Stop() error {
	if !c.running.Swap(false) {
		return nil
	}

	c.cancel()

	if c.detector != nil {
		c.detector.Stop()
	}
	if c.gossiper != nil {
		c.gossiper.Stop()
	}

	c.wg.Wait()

	c.logger.Info("cluster stopped")

	return nil
}

// ringUpdater updates the hash ring based on member events.
func (c *Cluster) ringUpdater() {
	defer c.wg.Done()

	for {
		select {
		case <-c.ctx.Done():
			return
		case event := <-c.members.Events():
			c.handleMemberEvent(event)
		}
	}
}

// handleMemberEvent updates the ring based on member state changes.
func (c *Cluster) handleMemberEvent(event MemberEvent) {
	switch event.Type {
	case MemberJoined, MemberAlive:
		c.ring.AddNode(hash.Node{
			ID:   event.Member.ID,
			Addr: event.Member.GRPCAddr,
		})
		c.logger.Debug("added node to ring",
			slog.String("id", event.Member.ID),
		)

	case MemberFailed, MemberLeft:
		c.ring.RemoveNode(event.Member.ID)
		c.logger.Debug("removed node from ring",
			slog.String("id", event.Member.ID),
		)
	}
}

// Local returns the local member.
func (c *Cluster) Local() *Member {
	return c.local
}

// Members returns the member list.
func (c *Cluster) Members() *MemberList {
	return c.members
}

// Ring returns the hash ring.
func (c *Cluster) Ring() *hash.Ring {
	return c.ring
}

// GetPrimaryNode returns the primary node for a key.
func (c *Cluster) GetPrimaryNode(key string) (*Member, bool) {
	node, ok := c.ring.GetNode(key)
	if !ok {
		return nil, false
	}
	return c.members.Get(node.ID)
}

// GetNodes returns the nodes responsible for a key (primary + replicas).
func (c *Cluster) GetNodes(key string) []*Member {
	nodes := c.ring.GetNodes(key, c.config.ReplicationFactor)

	members := make([]*Member, 0, len(nodes))
	for _, node := range nodes {
		if m, ok := c.members.Get(node.ID); ok {
			members = append(members, m)
		}
	}
	return members
}

// IsKeyLocal returns true if this node is responsible for the key.
func (c *Cluster) IsKeyLocal(key string) bool {
	nodes := c.GetNodes(key)
	for _, m := range nodes {
		if m.ID == c.local.ID {
			return true
		}
	}
	return false
}

// AliveMembers returns all alive members.
func (c *Cluster) AliveMembers() []*Member {
	return c.members.AliveMembers()
}

// AliveCount returns the number of alive members.
func (c *Cluster) AliveCount() int {
	return c.members.AliveCount()
}

// Resolve resolves a node ID to its address (implements transport.Resolver).
func (c *Cluster) Resolve(nodeID string) (string, error) {
	member, ok := c.members.Get(nodeID)
	if !ok {
		return "", fmt.Errorf("node %s not found", nodeID)
	}
	// Use GRPCAddr for transport resolution
	if member.GRPCAddr == "" {
		return "", fmt.Errorf("node %s has no gRPC address", nodeID)
	}
	return member.GRPCAddr, nil
}

// HandleGossip processes incoming gossip messages.
func (c *Cluster) HandleGossip(messages []GossipMessage) {
	if c.gossiper != nil {
		c.gossiper.HandleGossip(messages)
	}
}
