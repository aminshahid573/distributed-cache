package cluster

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// GossipConfig configures the gossip protocol.
type GossipConfig struct {
	// GossipInterval is the interval between gossip rounds.
	GossipInterval time.Duration
	// GossipNodes is the number of nodes to gossip to per round.
	GossipNodes int
	// PushPullInterval is the interval for full state sync.
	PushPullInterval time.Duration
}

// DefaultGossipConfig returns a default gossip configuration.
func DefaultGossipConfig() GossipConfig {
	return GossipConfig{
		GossipInterval:   200 * time.Millisecond,
		GossipNodes:      3,
		PushPullInterval: 30 * time.Second,
	}
}

// GossipTransport defines the transport interface for gossip.
type GossipTransport interface {
	// SendGossip sends gossip messages to a node.
	SendGossip(ctx context.Context, addr string, messages []GossipMessage) error
	// PushPull performs a full state exchange with a node.
	PushPull(ctx context.Context, addr string, local []*Member) ([]*Member, error)
}

// GossipMessage represents a gossip message.
type GossipMessage struct {
	Type        GossipMessageType
	Member      *Member
	Incarnation uint64
}

// GossipMessageType is the type of gossip message.
type GossipMessageType int

const (
	// GossipAlive indicates a member is alive.
	GossipAlive GossipMessageType = iota
	// GossipSuspect indicates a member is suspected.
	GossipSuspect
	// GossipDead indicates a member is dead.
	GossipDead
	// GossipLeft indicates a member has left.
	GossipLeft
)

// String returns the string representation.
func (t GossipMessageType) String() string {
	switch t {
	case GossipAlive:
		return "alive"
	case GossipSuspect:
		return "suspect"
	case GossipDead:
		return "dead"
	case GossipLeft:
		return "left"
	default:
		return "unknown"
	}
}

// Gossiper implements the gossip protocol for disseminating membership state.
type Gossiper struct {
	config    GossipConfig
	members   *MemberList
	transport GossipTransport
	logger    *slog.Logger

	// Broadcast queue
	mu         sync.Mutex
	broadcasts []GossipMessage

	// Lifecycle
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	running atomic.Bool
}

// NewGossiper creates a new gossiper.
func NewGossiper(config GossipConfig, members *MemberList, transport GossipTransport, logger *slog.Logger) *Gossiper {
	if logger == nil {
		logger = slog.Default()
	}

	ctx, cancel := context.WithCancel(context.Background())

	g := &Gossiper{
		config:     config,
		members:    members,
		transport:  transport,
		logger:     logger,
		broadcasts: make([]GossipMessage, 0),
		ctx:        ctx,
		cancel:     cancel,
	}

	return g
}

// Start begins the gossip protocol.
func (g *Gossiper) Start() {
	if g.running.Swap(true) {
		return
	}

	g.wg.Add(2)
	go g.gossipLoop()
	go g.pushPullLoop()

	// Subscribe to member events
	g.wg.Add(1)
	go g.eventLoop()

	g.logger.Info("gossiper started",
		slog.Duration("gossip_interval", g.config.GossipInterval),
		slog.Int("gossip_nodes", g.config.GossipNodes),
	)
}

// Stop stops the gossiper.
func (g *Gossiper) Stop() {
	if !g.running.Swap(false) {
		return
	}

	g.cancel()
	g.wg.Wait()

	g.logger.Info("gossiper stopped")
}

// Broadcast queues a message for broadcast.
func (g *Gossiper) Broadcast(msg GossipMessage) {
	g.mu.Lock()
	defer g.mu.Unlock()

	// Limit broadcast queue size
	const maxBroadcasts = 100
	if len(g.broadcasts) >= maxBroadcasts {
		// Remove oldest
		g.broadcasts = g.broadcasts[1:]
	}

	g.broadcasts = append(g.broadcasts, msg)
}

// gossipLoop runs the periodic gossip cycle.
func (g *Gossiper) gossipLoop() {
	defer g.wg.Done()

	ticker := time.NewTicker(g.config.GossipInterval)
	defer ticker.Stop()

	for {
		select {
		case <-g.ctx.Done():
			return
		case <-ticker.C:
			g.gossip()
		}
	}
}

// gossip sends gossip messages to random nodes.
func (g *Gossiper) gossip() {
	// Get messages to send
	g.mu.Lock()
	if len(g.broadcasts) == 0 {
		g.mu.Unlock()
		return
	}

	// Take a copy of broadcasts
	messages := make([]GossipMessage, len(g.broadcasts))
	copy(messages, g.broadcasts)

	// Decay broadcasts (reduce retransmissions)
	// Keep only recent broadcasts
	const maxAge = 10
	if len(g.broadcasts) > maxAge {
		g.broadcasts = g.broadcasts[len(g.broadcasts)-maxAge:]
	}
	g.mu.Unlock()

	// Select random nodes to gossip to
	targets := g.members.RandomMembers(g.config.GossipNodes)
	if len(targets) == 0 {
		return
	}

	// Send gossip to each target
	for _, target := range targets {
		go func(t *Member) {
			ctx, cancel := context.WithTimeout(g.ctx, time.Second)
			defer cancel()

			err := g.transport.SendGossip(ctx, t.Addr, messages)
			if err != nil {
				g.logger.Debug("gossip send failed",
					slog.String("target", t.ID),
					slog.String("error", err.Error()),
				)
			}
		}(target)
	}
}

// pushPullLoop runs periodic full state synchronization.
func (g *Gossiper) pushPullLoop() {
	defer g.wg.Done()

	ticker := time.NewTicker(g.config.PushPullInterval)
	defer ticker.Stop()

	for {
		select {
		case <-g.ctx.Done():
			return
		case <-ticker.C:
			g.pushPull()
		}
	}
}

// pushPull performs a full state exchange with a random node.
func (g *Gossiper) pushPull() {
	target := g.members.RandomMember()
	if target == nil {
		return
	}

	ctx, cancel := context.WithTimeout(g.ctx, 5*time.Second)
	defer cancel()

	localMembers := g.members.AllMembers()

	remoteMembers, err := g.transport.PushPull(ctx, target.Addr, localMembers)
	if err != nil {
		g.logger.Debug("push-pull failed",
			slog.String("target", target.ID),
			slog.String("error", err.Error()),
		)
		return
	}

	// Merge remote state
	g.members.Merge(remoteMembers)

	g.logger.Debug("push-pull completed",
		slog.String("target", target.ID),
		slog.Int("received", len(remoteMembers)),
	)
}

// eventLoop listens for member events and broadcasts them.
func (g *Gossiper) eventLoop() {
	defer g.wg.Done()

	for {
		select {
		case <-g.ctx.Done():
			return
		case event := <-g.members.Events():
			g.handleEvent(event)
		}
	}
}

// handleEvent broadcasts a member event.
func (g *Gossiper) handleEvent(event MemberEvent) {
	var msgType GossipMessageType

	switch event.Type {
	case MemberJoined, MemberAlive:
		msgType = GossipAlive
	case MemberSuspect:
		msgType = GossipSuspect
	case MemberFailed:
		msgType = GossipDead
	case MemberLeft:
		msgType = GossipLeft
	default:
		return
	}

	g.Broadcast(GossipMessage{
		Type:        msgType,
		Member:      event.Member,
		Incarnation: event.Member.Incarnation,
	})
}

// HandleGossip processes received gossip messages.
func (g *Gossiper) HandleGossip(messages []GossipMessage) {
	for _, msg := range messages {
		g.handleGossipMessage(msg)
	}
}

// handleGossipMessage processes a single gossip message.
func (g *Gossiper) handleGossipMessage(msg GossipMessage) {
	if msg.Member == nil {
		return
	}

	memberID := msg.Member.ID

	// Don't process gossip about ourselves (except alive refutations)
	if memberID == g.members.Local().ID {
		if msg.Type == GossipSuspect || msg.Type == GossipDead {
			// Refute by incrementing incarnation and broadcasting alive
			g.refute()
		}
		return
	}

	existing, exists := g.members.Get(memberID)

	switch msg.Type {
	case GossipAlive:
		if !exists {
			// New member
			g.members.Add(msg.Member)
		} else if msg.Incarnation > existing.Incarnation {
			// Update with newer incarnation
			existing.mu.Lock()
			existing.State = StateAlive
			existing.Incarnation = msg.Incarnation
			existing.mu.Unlock()
			existing.Touch()
		} else if msg.Incarnation == existing.Incarnation && existing.GetState() != StateAlive {
			// Same incarnation but we thought it was suspect/dead
			g.members.MarkAlive(memberID)
		}

	case GossipSuspect:
		if !exists {
			// Add as suspect
			msg.Member.State = StateSuspect
			g.members.Add(msg.Member)
		} else if msg.Incarnation >= existing.Incarnation {
			if existing.GetState() == StateAlive {
				g.members.MarkSuspect(memberID)
			}
		}

	case GossipDead:
		if exists && msg.Incarnation >= existing.Incarnation {
			g.members.MarkDead(memberID)
		}

	case GossipLeft:
		if exists {
			existing.SetState(StateLeft)
			g.members.Remove(memberID)
		}
	}
}

// refute refutes suspicion about ourselves.
func (g *Gossiper) refute() {
	local := g.members.Local()
	local.mu.Lock()
	local.Incarnation++
	incarnation := local.Incarnation
	local.mu.Unlock()

	g.logger.Info("refuting suspicion",
		slog.Uint64("incarnation", incarnation),
	)

	g.Broadcast(GossipMessage{
		Type:        GossipAlive,
		Member:      local.Clone(),
		Incarnation: incarnation,
	})
}
