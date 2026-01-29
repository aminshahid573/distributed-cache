// Package cluster provides cluster membership and failure detection.
package cluster

import (
	"sync"
	"time"
)

// NodeState represents the state of a node in the cluster.
type NodeState int

const (
	// StateUnknown is the default state.
	StateUnknown NodeState = iota
	// StateAlive means the node is healthy and responding.
	StateAlive
	// StateSuspect means the node may be failing (missed heartbeats).
	StateSuspect
	// StateDead means the node is considered dead and removed from the ring.
	StateDead
	// StateLeft means the node has gracefully left the cluster.
	StateLeft
)

// String returns the string representation of the state.
func (s NodeState) String() string {
	switch s {
	case StateAlive:
		return "alive"
	case StateSuspect:
		return "suspect"
	case StateDead:
		return "dead"
	case StateLeft:
		return "left"
	default:
		return "unknown"
	}
}

// Member represents a node in the cluster.
type Member struct {
	ID       string
	Addr     string // gossip address (host:port)
	GRPCAddr string // gRPC address for cache operations
	HTTPAddr string // HTTP address for API
	State    NodeState

	// Metadata
	LastSeen    time.Time // last time we heard from this node
	SuspectTime time.Time // when the node became suspect
	Incarnation uint64    // incarnation number for crdt-style conflict resolution

	mu sync.RWMutex
}

// NewMember creates a new cluster member.
func NewMember(id, addr, grpcAddr, httpAddr string) *Member {
	return &Member{
		ID:          id,
		Addr:        addr,
		GRPCAddr:    grpcAddr,
		HTTPAddr:    httpAddr,
		State:       StateAlive,
		LastSeen:    time.Now(),
		Incarnation: 1,
	}
}

// SetState updates the member's state.
func (m *Member) SetState(state NodeState) {
	m.mu.Lock()
	defer m.mu.Unlock()

	oldState := m.State
	m.State = state

	if state == StateSuspect && oldState != StateSuspect {
		m.SuspectTime = time.Now()
	}
}

// GetState returns the member's current state.
func (m *Member) GetState() NodeState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.State
}

// Touch updates the last seen time.
func (m *Member) Touch() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.LastSeen = time.Now()
}

// IsAlive returns true if the member is in the alive state.
func (m *Member) IsAlive() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.State == StateAlive
}

// Clone creates a copy of the member.
func (m *Member) Clone() *Member {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return &Member{
		ID:          m.ID,
		Addr:        m.Addr,
		GRPCAddr:    m.GRPCAddr,
		HTTPAddr:    m.HTTPAddr,
		State:       m.State,
		LastSeen:    m.LastSeen,
		SuspectTime: m.SuspectTime,
		Incarnation: m.Incarnation,
	}
}

// MemberEvent represents a change in member state.
type MemberEvent struct {
	Type   MemberEventType
	Member *Member
}

// MemberEventType is the type of member event.
type MemberEventType int

const (
	// MemberJoined indicates a new member joined the cluster.
	MemberJoined MemberEventType = iota
	// MemberLeft indicates a member gracefully left.
	MemberLeft
	// MemberFailed indicates a member was detected as failed.
	MemberFailed
	// MemberSuspect indicates a member is suspected of failing.
	MemberSuspect
	// MemberAlive indicates a member is alive (recovered from suspect).
	MemberAlive
)

// String returns the string representation of the event type.
func (t MemberEventType) String() string {
	switch t {
	case MemberJoined:
		return "joined"
	case MemberLeft:
		return "left"
	case MemberFailed:
		return "failed"
	case MemberSuspect:
		return "suspect"
	case MemberAlive:
		return "alive"
	default:
		return "unknown"
	}
}
