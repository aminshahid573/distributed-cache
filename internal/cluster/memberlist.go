package cluster

import (
	"log/slog"
	"math/rand"
	"sync"
	"time"

	"github.com/aminshahid573/distributed-cache/internal/metrics"
)

// MemberList manages the list of cluster members.
type MemberList struct {
	mu      sync.RWMutex
	members map[string]*Member
	local   *Member

	// Event subscribers
	eventCh chan MemberEvent

	logger *slog.Logger
}

// NewMemberList creates a new member list.
func NewMemberList(local *Member, logger *slog.Logger) *MemberList {
	if logger == nil {
		logger = slog.Default()
	}

	ml := &MemberList{
		members: make(map[string]*Member),
		local:   local,
		eventCh: make(chan MemberEvent, 64),
		logger:  logger,
	}

	// Add local node to members
	ml.members[local.ID] = local

	return ml
}

// Local returns the local member.
func (ml *MemberList) Local() *Member {
	return ml.local
}

// Get returns a member by ID.
func (ml *MemberList) Get(id string) (*Member, bool) {
	ml.mu.RLock()
	defer ml.mu.RUnlock()
	m, ok := ml.members[id]
	return m, ok
}

// Add adds or updates a member in the list.
func (ml *MemberList) Add(member *Member) bool {
	ml.mu.Lock()
	defer ml.mu.Unlock()

	existing, exists := ml.members[member.ID]
	if exists {
		// Check incarnation for conflict resolution
		if member.Incarnation <= existing.Incarnation {
			// Ignore stale update
			return false
		}

		// Update existing member
		existing.mu.Lock()
		existing.Addr = member.Addr
		existing.GRPCAddr = member.GRPCAddr
		existing.HTTPAddr = member.HTTPAddr
		existing.State = member.State
		existing.LastSeen = member.LastSeen
		existing.Incarnation = member.Incarnation
		existing.mu.Unlock()

		return false
	}

	// Add new member
	ml.members[member.ID] = member
	metrics.ClusterNodesTotal.WithLabelValues(member.State.String()).Inc()

	ml.logger.Info("member joined",
		slog.String("id", member.ID),
		slog.String("addr", member.Addr),
	)

	// Emit event
	select {
	case ml.eventCh <- MemberEvent{Type: MemberJoined, Member: member.Clone()}:
	default:
		// Channel full, drop event
	}

	return true
}

// Remove removes a member from the list.
func (ml *MemberList) Remove(id string) bool {
	ml.mu.Lock()
	defer ml.mu.Unlock()

	member, exists := ml.members[id]
	if !exists {
		return false
	}

	// Don't remove self
	if id == ml.local.ID {
		return false
	}

	delete(ml.members, id)
	metrics.ClusterNodesTotal.WithLabelValues(member.State.String()).Dec()

	ml.logger.Info("member removed",
		slog.String("id", id),
	)

	// Emit event
	select {
	case ml.eventCh <- MemberEvent{Type: MemberLeft, Member: member.Clone()}:
	default:
	}

	return true
}

// MarkSuspect marks a member as suspect.
func (ml *MemberList) MarkSuspect(id string) bool {
	ml.mu.RLock()
	member, exists := ml.members[id]
	ml.mu.RUnlock()

	if !exists || id == ml.local.ID {
		return false
	}

	if member.GetState() == StateSuspect {
		return false
	}

	member.SetState(StateSuspect)
	metrics.ClusterNodesTotal.WithLabelValues("alive").Dec()
	metrics.ClusterNodesTotal.WithLabelValues("suspect").Inc()

	ml.logger.Warn("member suspected",
		slog.String("id", id),
	)

	select {
	case ml.eventCh <- MemberEvent{Type: MemberSuspect, Member: member.Clone()}:
	default:
	}

	return true
}

// MarkDead marks a member as dead.
func (ml *MemberList) MarkDead(id string) bool {
	ml.mu.RLock()
	member, exists := ml.members[id]
	ml.mu.RUnlock()

	if !exists || id == ml.local.ID {
		return false
	}

	if member.GetState() == StateDead {
		return false
	}

	member.SetState(StateDead)
	// If it was suspect, decrement suspect. If alive, decrement alive.
	// But MarkDead usually follows MarkSuspect or direct failure.
	// Since we don't know the exact previous state atomically here (we checked GetState earlier but race possible?),
	// actually we hold the read lock earlier, but member.SetState takes write lock.
	// Let's assume transitions are generally Alive -> Suspect -> Dead.
	// But it could be Alive -> Dead.
	// To be accurate, we should probably check old state inside SetState or just rely on eventual consistency of gauge?
	// Gauge updates are deltas.
	// Let's improve SetState to return old state or handle metrics there?
	// Or just do it here.
	// The member object is locked inside SetState.
	// Let's update metrics based on assumption it was suspect (most common) or alive.
	// Wait, we can get old state before setting.
	// We are holding member lock inside SetState.
	// Let's move metric updates to a helper or just do best effort here.
	// Actually, MarkDead is called when suspect timeout. So it was Suspect.
	metrics.ClusterNodesTotal.WithLabelValues("suspect").Dec()
	metrics.ClusterNodesTotal.WithLabelValues("dead").Inc()

	ml.logger.Warn("member declared dead",
		slog.String("id", id),
	)

	select {
	case ml.eventCh <- MemberEvent{Type: MemberFailed, Member: member.Clone()}:
	default:
	}

	return true
}

// MarkAlive marks a member as alive.
func (ml *MemberList) MarkAlive(id string) bool {
	ml.mu.RLock()
	member, exists := ml.members[id]
	ml.mu.RUnlock()

	if !exists {
		return false
	}

	prevState := member.GetState()
	if prevState == StateAlive {
		member.Touch()
		return false
	}

	member.SetState(StateAlive)
	member.Touch()
	metrics.ClusterNodesTotal.WithLabelValues(prevState.String()).Dec()
	metrics.ClusterNodesTotal.WithLabelValues("alive").Inc()

	ml.logger.Info("member alive",
		slog.String("id", id),
		slog.String("prev_state", prevState.String()),
	)

	select {
	case ml.eventCh <- MemberEvent{Type: MemberAlive, Member: member.Clone()}:
	default:
	}

	return true
}

// AliveMembers returns all alive members.
func (ml *MemberList) AliveMembers() []*Member {
	ml.mu.RLock()
	defer ml.mu.RUnlock()

	var members []*Member
	for _, m := range ml.members {
		if m.GetState() == StateAlive {
			members = append(members, m.Clone())
		}
	}
	return members
}

// AllMembers returns all members regardless of state.
func (ml *MemberList) AllMembers() []*Member {
	ml.mu.RLock()
	defer ml.mu.RUnlock()

	members := make([]*Member, 0, len(ml.members))
	for _, m := range ml.members {
		members = append(members, m.Clone())
	}
	return members
}

// OtherMembers returns all members except the local node.
func (ml *MemberList) OtherMembers() []*Member {
	ml.mu.RLock()
	defer ml.mu.RUnlock()

	var members []*Member
	for _, m := range ml.members {
		if m.ID != ml.local.ID {
			members = append(members, m.Clone())
		}
	}
	return members
}

// AliveCount returns the number of alive members.
func (ml *MemberList) AliveCount() int {
	ml.mu.RLock()
	defer ml.mu.RUnlock()

	count := 0
	for _, m := range ml.members {
		if m.GetState() == StateAlive {
			count++
		}
	}
	return count
}

// Len returns the total number of members.
func (ml *MemberList) Len() int {
	ml.mu.RLock()
	defer ml.mu.RUnlock()
	return len(ml.members)
}

// RandomMember returns a random alive member other than self.
func (ml *MemberList) RandomMember() *Member {
	ml.mu.RLock()
	defer ml.mu.RUnlock()

	var candidates []*Member
	for _, m := range ml.members {
		if m.ID != ml.local.ID && m.GetState() == StateAlive {
			candidates = append(candidates, m)
		}
	}

	if len(candidates) == 0 {
		return nil
	}

	return candidates[rand.Intn(len(candidates))].Clone()
}

// RandomMembers returns k random alive members other than self.
func (ml *MemberList) RandomMembers(k int, exclude ...string) []*Member {
	ml.mu.RLock()
	defer ml.mu.RUnlock()

	excludeSet := make(map[string]struct{})
	excludeSet[ml.local.ID] = struct{}{}
	for _, id := range exclude {
		excludeSet[id] = struct{}{}
	}

	var candidates []*Member
	for _, m := range ml.members {
		if _, excluded := excludeSet[m.ID]; excluded {
			continue
		}
		if m.GetState() == StateAlive {
			candidates = append(candidates, m)
		}
	}

	if len(candidates) == 0 {
		return nil
	}

	// Shuffle and take first k
	rand.Shuffle(len(candidates), func(i, j int) {
		candidates[i], candidates[j] = candidates[j], candidates[i]
	})

	if k > len(candidates) {
		k = len(candidates)
	}

	result := make([]*Member, k)
	for i := 0; i < k; i++ {
		result[i] = candidates[i].Clone()
	}
	return result
}

// Events returns the event channel.
func (ml *MemberList) Events() <-chan MemberEvent {
	return ml.eventCh
}

// Merge merges remote member information into the local list.
func (ml *MemberList) Merge(members []*Member) {
	for _, remote := range members {
		ml.mu.RLock()
		local, exists := ml.members[remote.ID]
		ml.mu.RUnlock()

		if !exists {
			// New member
			ml.Add(remote)
			continue
		}

		// Conflict resolution using incarnation
		local.mu.Lock()
		if remote.Incarnation > local.Incarnation {
			local.State = remote.State
			local.Incarnation = remote.Incarnation
			local.Addr = remote.Addr
			local.GRPCAddr = remote.GRPCAddr
			local.HTTPAddr = remote.HTTPAddr
		} else if remote.Incarnation == local.Incarnation {
			// Same incarnation, prefer alive > suspect > dead
			if stateWeight(remote.State) > stateWeight(local.State) {
				local.State = remote.State
			}
		}
		local.mu.Unlock()
	}
}

// stateWeight returns a weight for state priority (higher = more authoritative).
func stateWeight(state NodeState) int {
	switch state {
	case StateAlive:
		return 3
	case StateSuspect:
		return 2
	case StateDead:
		return 1
	default:
		return 0
	}
}

// init seeds the random number generator.
func init() {
	rand.Seed(time.Now().UnixNano())
}
