package cluster

import (
	"testing"
	"time"
)

func TestMember_NewMember(t *testing.T) {
	m := NewMember("node-1", "localhost:7000", "localhost:9000", "localhost:8080")

	if m.ID != "node-1" {
		t.Errorf("expected ID node-1, got %s", m.ID)
	}
	if m.Addr != "localhost:7000" {
		t.Errorf("expected Addr localhost:7000, got %s", m.Addr)
	}
	if m.State != StateAlive {
		t.Errorf("expected StateAlive, got %s", m.State)
	}
	if m.Incarnation != 1 {
		t.Errorf("expected Incarnation 1, got %d", m.Incarnation)
	}
}

func TestMember_SetState(t *testing.T) {
	m := NewMember("node-1", "localhost:7000", "", "")

	m.SetState(StateSuspect)
	if m.GetState() != StateSuspect {
		t.Errorf("expected StateSuspect, got %s", m.GetState())
	}

	// Check that SuspectTime was set
	if m.SuspectTime.IsZero() {
		t.Error("expected SuspectTime to be set")
	}

	m.SetState(StateDead)
	if m.GetState() != StateDead {
		t.Errorf("expected StateDead, got %s", m.GetState())
	}
}

func TestMember_Touch(t *testing.T) {
	m := NewMember("node-1", "localhost:7000", "", "")
	originalTime := m.LastSeen

	time.Sleep(10 * time.Millisecond)
	m.Touch()

	if !m.LastSeen.After(originalTime) {
		t.Error("expected LastSeen to be updated")
	}
}

func TestMember_IsAlive(t *testing.T) {
	m := NewMember("node-1", "localhost:7000", "", "")

	if !m.IsAlive() {
		t.Error("expected IsAlive to be true for new member")
	}

	m.SetState(StateSuspect)
	if m.IsAlive() {
		t.Error("expected IsAlive to be false for suspect member")
	}
}

func TestMember_Clone(t *testing.T) {
	m := NewMember("node-1", "localhost:7000", "localhost:9000", "localhost:8080")
	m.SetState(StateSuspect)

	clone := m.Clone()

	if clone.ID != m.ID {
		t.Error("clone ID mismatch")
	}
	if clone.State != m.State {
		t.Error("clone State mismatch")
	}

	// Modify original, clone should not change
	m.SetState(StateDead)
	if clone.GetState() == StateDead {
		t.Error("clone should not be affected by original changes")
	}
}

func TestNodeState_String(t *testing.T) {
	tests := []struct {
		state    NodeState
		expected string
	}{
		{StateUnknown, "unknown"},
		{StateAlive, "alive"},
		{StateSuspect, "suspect"},
		{StateDead, "dead"},
		{StateLeft, "left"},
	}

	for _, tt := range tests {
		if tt.state.String() != tt.expected {
			t.Errorf("expected %s, got %s", tt.expected, tt.state.String())
		}
	}
}

func TestMemberEventType_String(t *testing.T) {
	tests := []struct {
		event    MemberEventType
		expected string
	}{
		{MemberJoined, "joined"},
		{MemberLeft, "left"},
		{MemberFailed, "failed"},
		{MemberSuspect, "suspect"},
		{MemberAlive, "alive"},
	}

	for _, tt := range tests {
		if tt.event.String() != tt.expected {
			t.Errorf("expected %s, got %s", tt.expected, tt.event.String())
		}
	}
}
