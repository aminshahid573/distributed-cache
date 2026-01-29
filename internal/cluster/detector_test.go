package cluster

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// mockTransport is a mock implementation of Transport for testing.
type mockTransport struct {
	pingFunc         func(ctx context.Context, addr string) error
	pingIndirectFunc func(ctx context.Context, inter, target string) error
	pingCount        atomic.Int32
}

func (m *mockTransport) Ping(ctx context.Context, addr string) error {
	m.pingCount.Add(1)
	if m.pingFunc != nil {
		return m.pingFunc(ctx, addr)
	}
	return nil
}

func (m *mockTransport) PingIndirect(ctx context.Context, inter, target string) error {
	if m.pingIndirectFunc != nil {
		return m.pingIndirectFunc(ctx, inter, target)
	}
	return nil
}

func TestFailureDetector_StartStop(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)
	transport := &mockTransport{}

	fd := NewFailureDetector(DefaultDetectorConfig(), ml, transport, nil)

	fd.Start()
	if !fd.running.Load() {
		t.Error("expected detector to be running")
	}

	fd.Stop()
	if fd.running.Load() {
		t.Error("expected detector to be stopped")
	}
}

func TestFailureDetector_ProbeSuccess(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)

	// Add a node to probe
	ml.Add(NewMember("node-1", "localhost:7001", "", ""))

	transport := &mockTransport{
		pingFunc: func(ctx context.Context, addr string) error {
			return nil // ping succeeds
		},
	}

	config := DefaultDetectorConfig()
	config.ProbeInterval = 50 * time.Millisecond
	fd := NewFailureDetector(config, ml, transport, nil)

	fd.Start()
	defer fd.Stop()

	// Wait for a few probe cycles
	time.Sleep(200 * time.Millisecond)

	// Node should still be alive
	m, _ := ml.Get("node-1")
	if m.GetState() != StateAlive {
		t.Errorf("expected StateAlive, got %s", m.GetState())
	}

	if transport.pingCount.Load() == 0 {
		t.Error("expected at least one ping")
	}
}

func TestFailureDetector_ProbeFailure(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)

	ml.Add(NewMember("node-1", "localhost:7001", "", ""))

	transport := &mockTransport{
		pingFunc: func(ctx context.Context, addr string) error {
			return errors.New("connection refused")
		},
		pingIndirectFunc: func(ctx context.Context, inter, target string) error {
			return errors.New("indirect also failed")
		},
	}

	config := DefaultDetectorConfig()
	config.ProbeInterval = 50 * time.Millisecond
	config.ProbeTimeout = 20 * time.Millisecond
	fd := NewFailureDetector(config, ml, transport, nil)

	fd.Start()
	defer fd.Stop()

	// Wait for probe to fail
	time.Sleep(150 * time.Millisecond)

	// Node should be suspect
	m, _ := ml.Get("node-1")
	if m.GetState() != StateSuspect {
		t.Errorf("expected StateSuspect, got %s", m.GetState())
	}
}

func TestFailureDetector_SuspicionTimeout(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)

	ml.Add(NewMember("node-1", "localhost:7001", "", ""))

	transport := &mockTransport{
		pingFunc: func(ctx context.Context, addr string) error {
			return errors.New("failed")
		},
	}

	config := DefaultDetectorConfig()
	config.ProbeInterval = 20 * time.Millisecond
	config.ProbeTimeout = 10 * time.Millisecond
	config.SuspicionMult = 1 // Very short suspicion timeout
	fd := NewFailureDetector(config, ml, transport, nil)

	fd.Start()
	defer fd.Stop()

	// Wait for suspicion to expire
	time.Sleep(200 * time.Millisecond)

	// Node should be dead
	m, _ := ml.Get("node-1")
	if m.GetState() != StateDead {
		t.Errorf("expected StateDead, got %s", m.GetState())
	}
}

func TestFailureDetector_NoOtherMembers(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)

	transport := &mockTransport{}

	config := DefaultDetectorConfig()
	config.ProbeInterval = 20 * time.Millisecond
	fd := NewFailureDetector(config, ml, transport, nil)

	fd.Start()
	defer fd.Stop()

	time.Sleep(100 * time.Millisecond)

	// No pings should have been sent
	if transport.pingCount.Load() > 0 {
		t.Error("expected no pings when no other members")
	}
}

func TestLog2(t *testing.T) {
	tests := []struct {
		n        int
		expected float64
	}{
		{1, 1},
		{2, 1},
		{4, 2},
		{8, 3},
		{16, 4},
	}

	for _, tt := range tests {
		result := log2(tt.n)
		if result != tt.expected {
			t.Errorf("log2(%d) = %f, expected %f", tt.n, result, tt.expected)
		}
	}
}

// mockGossipTransport is a mock for GossipTransport.
type mockGossipTransport struct {
	mu           sync.Mutex
	sentMessages [][]GossipMessage
	pushPullFunc func(ctx context.Context, addr string, local []*Member) ([]*Member, error)
}

func (m *mockGossipTransport) SendGossip(ctx context.Context, addr string, messages []GossipMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sentMessages = append(m.sentMessages, messages)
	return nil
}

func (m *mockGossipTransport) PushPull(ctx context.Context, addr string, local []*Member) ([]*Member, error) {
	if m.pushPullFunc != nil {
		return m.pushPullFunc(ctx, addr, local)
	}
	return nil, nil
}

func (m *mockGossipTransport) getSentCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.sentMessages)
}

func TestGossiper_StartStop(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)
	transport := &mockGossipTransport{}

	g := NewGossiper(DefaultGossipConfig(), ml, transport, nil)

	g.Start()
	if !g.running.Load() {
		t.Error("expected gossiper to be running")
	}

	g.Stop()
	if g.running.Load() {
		t.Error("expected gossiper to be stopped")
	}
}

func TestGossiper_Broadcast(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)
	ml.Add(NewMember("node-1", "localhost:7001", "", ""))

	transport := &mockGossipTransport{}

	config := DefaultGossipConfig()
	config.GossipInterval = 50 * time.Millisecond
	g := NewGossiper(config, ml, transport, nil)

	g.Start()
	defer g.Stop()

	// Broadcast a message
	g.Broadcast(GossipMessage{
		Type:        GossipAlive,
		Member:      local.Clone(),
		Incarnation: 1,
	})

	// Wait for gossip to send
	time.Sleep(150 * time.Millisecond)

	if transport.getSentCount() == 0 {
		t.Error("expected gossip to be sent")
	}
}

func TestGossiper_HandleGossipAlive(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)
	transport := &mockGossipTransport{}

	g := NewGossiper(DefaultGossipConfig(), ml, transport, nil)

	// Handle alive gossip for new member
	g.HandleGossip([]GossipMessage{
		{
			Type: GossipAlive,
			Member: &Member{
				ID:          "node-1",
				Addr:        "localhost:7001",
				Incarnation: 1,
				State:       StateAlive,
			},
			Incarnation: 1,
		},
	})

	// Should have added the member
	if ml.Len() != 2 {
		t.Errorf("expected 2 members, got %d", ml.Len())
	}

	m, ok := ml.Get("node-1")
	if !ok {
		t.Fatal("expected to find node-1")
	}
	if m.GetState() != StateAlive {
		t.Errorf("expected StateAlive, got %s", m.GetState())
	}
}

func TestGossiper_HandleGossipSuspect(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)
	ml.Add(NewMember("node-1", "localhost:7001", "", ""))

	transport := &mockGossipTransport{}
	g := NewGossiper(DefaultGossipConfig(), ml, transport, nil)

	// Handle suspect gossip
	g.HandleGossip([]GossipMessage{
		{
			Type: GossipSuspect,
			Member: &Member{
				ID:          "node-1",
				Addr:        "localhost:7001",
				Incarnation: 1,
				State:       StateSuspect,
			},
			Incarnation: 1,
		},
	})

	m, _ := ml.Get("node-1")
	if m.GetState() != StateSuspect {
		t.Errorf("expected StateSuspect, got %s", m.GetState())
	}
}

func TestGossiper_HandleGossipDead(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)
	ml.Add(NewMember("node-1", "localhost:7001", "", ""))

	transport := &mockGossipTransport{}
	g := NewGossiper(DefaultGossipConfig(), ml, transport, nil)

	// Handle dead gossip
	g.HandleGossip([]GossipMessage{
		{
			Type: GossipDead,
			Member: &Member{
				ID:          "node-1",
				Addr:        "localhost:7001",
				Incarnation: 1,
			},
			Incarnation: 1,
		},
	})

	m, _ := ml.Get("node-1")
	if m.GetState() != StateDead {
		t.Errorf("expected StateDead, got %s", m.GetState())
	}
}

func TestGossiper_Refute(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)
	ml.Add(NewMember("node-1", "localhost:7001", "", ""))

	transport := &mockGossipTransport{}
	g := NewGossiper(DefaultGossipConfig(), ml, transport, nil)

	initialIncarnation := local.Incarnation

	// Receive gossip that we are suspect
	g.HandleGossip([]GossipMessage{
		{
			Type: GossipSuspect,
			Member: &Member{
				ID:          "local",
				Addr:        "localhost:7000",
				Incarnation: 1,
			},
			Incarnation: 1,
		},
	})

	// Incarnation should be incremented (refutation)
	if local.Incarnation <= initialIncarnation {
		t.Error("expected incarnation to be incremented for refutation")
	}

	// Should have broadcast an alive message
	g.mu.Lock()
	hasBroadcast := len(g.broadcasts) > 0
	g.mu.Unlock()

	if !hasBroadcast {
		t.Error("expected alive broadcast for refutation")
	}
}

func TestGossipMessageType_String(t *testing.T) {
	tests := []struct {
		msgType  GossipMessageType
		expected string
	}{
		{GossipAlive, "alive"},
		{GossipSuspect, "suspect"},
		{GossipDead, "dead"},
		{GossipLeft, "left"},
	}

	for _, tt := range tests {
		if tt.msgType.String() != tt.expected {
			t.Errorf("expected %s, got %s", tt.expected, tt.msgType.String())
		}
	}
}
