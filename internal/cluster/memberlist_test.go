package cluster

import (
	"testing"
	"time"
)

func TestMemberList_NewMemberList(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)

	if ml.Len() != 1 {
		t.Errorf("expected 1 member, got %d", ml.Len())
	}

	if ml.Local().ID != "local" {
		t.Errorf("expected local ID 'local', got %s", ml.Local().ID)
	}
}

func TestMemberList_Add(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)

	m := NewMember("node-1", "localhost:7001", "", "")
	added := ml.Add(m)

	if !added {
		t.Error("expected Add to return true for new member")
	}

	if ml.Len() != 2 {
		t.Errorf("expected 2 members, got %d", ml.Len())
	}

	// Adding duplicate should not add
	added = ml.Add(m)
	if added {
		t.Error("expected Add to return false for duplicate")
	}

	if ml.Len() != 2 {
		t.Errorf("expected still 2 members, got %d", ml.Len())
	}
}

func TestMemberList_Get(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)

	m := NewMember("node-1", "localhost:7001", "", "")
	ml.Add(m)

	got, ok := ml.Get("node-1")
	if !ok {
		t.Fatal("expected to find node-1")
	}
	if got.ID != "node-1" {
		t.Errorf("expected ID node-1, got %s", got.ID)
	}

	_, ok = ml.Get("nonexistent")
	if ok {
		t.Error("expected not to find nonexistent")
	}
}

func TestMemberList_Remove(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)

	m := NewMember("node-1", "localhost:7001", "", "")
	ml.Add(m)

	removed := ml.Remove("node-1")
	if !removed {
		t.Error("expected Remove to return true")
	}

	if ml.Len() != 1 {
		t.Errorf("expected 1 member after remove, got %d", ml.Len())
	}

	// Cannot remove self
	removed = ml.Remove("local")
	if removed {
		t.Error("expected Remove to return false for local node")
	}

	// Cannot remove nonexistent
	removed = ml.Remove("nonexistent")
	if removed {
		t.Error("expected Remove to return false for nonexistent")
	}
}

func TestMemberList_MarkSuspect(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)

	m := NewMember("node-1", "localhost:7001", "", "")
	ml.Add(m)

	marked := ml.MarkSuspect("node-1")
	if !marked {
		t.Error("expected MarkSuspect to return true")
	}

	got, _ := ml.Get("node-1")
	if got.GetState() != StateSuspect {
		t.Errorf("expected StateSuspect, got %s", got.GetState())
	}

	// Cannot mark self as suspect
	marked = ml.MarkSuspect("local")
	if marked {
		t.Error("expected MarkSuspect to return false for local")
	}
}

func TestMemberList_MarkDead(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)

	m := NewMember("node-1", "localhost:7001", "", "")
	ml.Add(m)

	marked := ml.MarkDead("node-1")
	if !marked {
		t.Error("expected MarkDead to return true")
	}

	got, _ := ml.Get("node-1")
	if got.GetState() != StateDead {
		t.Errorf("expected StateDead, got %s", got.GetState())
	}
}

func TestMemberList_MarkAlive(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)

	m := NewMember("node-1", "localhost:7001", "", "")
	ml.Add(m)
	ml.MarkSuspect("node-1")

	marked := ml.MarkAlive("node-1")
	if !marked {
		t.Error("expected MarkAlive to return true")
	}

	got, _ := ml.Get("node-1")
	if got.GetState() != StateAlive {
		t.Errorf("expected StateAlive, got %s", got.GetState())
	}
}

func TestMemberList_AliveMembers(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)

	ml.Add(NewMember("node-1", "localhost:7001", "", ""))
	ml.Add(NewMember("node-2", "localhost:7002", "", ""))
	ml.Add(NewMember("node-3", "localhost:7003", "", ""))
	ml.MarkDead("node-2")

	alive := ml.AliveMembers()
	if len(alive) != 3 { // local + node-1 + node-3
		t.Errorf("expected 3 alive members, got %d", len(alive))
	}
}

func TestMemberList_OtherMembers(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)

	ml.Add(NewMember("node-1", "localhost:7001", "", ""))
	ml.Add(NewMember("node-2", "localhost:7002", "", ""))

	others := ml.OtherMembers()
	if len(others) != 2 {
		t.Errorf("expected 2 other members, got %d", len(others))
	}

	for _, m := range others {
		if m.ID == "local" {
			t.Error("OtherMembers should not include local")
		}
	}
}

func TestMemberList_RandomMember(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)

	// No other members
	m := ml.RandomMember()
	if m != nil {
		t.Error("expected nil when no other members")
	}

	ml.Add(NewMember("node-1", "localhost:7001", "", ""))

	m = ml.RandomMember()
	if m == nil {
		t.Fatal("expected a random member")
	}
	if m.ID == "local" {
		t.Error("RandomMember should not return local")
	}
}

func TestMemberList_RandomMembers(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)

	for i := 1; i <= 5; i++ {
		ml.Add(NewMember(
			"node-"+string(rune('0'+i)),
			"localhost:700"+string(rune('0'+i)),
			"", "",
		))
	}

	members := ml.RandomMembers(3)
	if len(members) != 3 {
		t.Errorf("expected 3 random members, got %d", len(members))
	}

	// Should not include local
	for _, m := range members {
		if m.ID == "local" {
			t.Error("RandomMembers should not include local")
		}
	}

	// Request more than available
	members = ml.RandomMembers(10)
	if len(members) != 5 {
		t.Errorf("expected 5 members (all available), got %d", len(members))
	}
}

func TestMemberList_RandomMembers_Exclude(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)

	ml.Add(NewMember("node-1", "localhost:7001", "", ""))
	ml.Add(NewMember("node-2", "localhost:7002", "", ""))
	ml.Add(NewMember("node-3", "localhost:7003", "", ""))

	members := ml.RandomMembers(3, "node-1")
	if len(members) != 2 {
		t.Errorf("expected 2 members after exclusion, got %d", len(members))
	}

	for _, m := range members {
		if m.ID == "node-1" {
			t.Error("excluded member should not be returned")
		}
	}
}

func TestMemberList_Merge(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)

	// Add existing member
	ml.Add(NewMember("node-1", "localhost:7001", "", ""))

	// Merge with new and updated members
	remote := []*Member{
		{ID: "node-1", Addr: "localhost:7001", Incarnation: 2, State: StateAlive},
		{ID: "node-2", Addr: "localhost:7002", Incarnation: 1, State: StateAlive},
	}

	ml.Merge(remote)

	// Should have 3 members now
	if ml.Len() != 3 {
		t.Errorf("expected 3 members after merge, got %d", ml.Len())
	}

	// Check incarnation was updated
	m, _ := ml.Get("node-1")
	if m.Incarnation != 2 {
		t.Errorf("expected incarnation 2, got %d", m.Incarnation)
	}
}

func TestMemberList_Events(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)

	// Add a member and check for event
	go func() {
		time.Sleep(10 * time.Millisecond)
		ml.Add(NewMember("node-1", "localhost:7001", "", ""))
	}()

	select {
	case event := <-ml.Events():
		if event.Type != MemberJoined {
			t.Errorf("expected MemberJoined event, got %s", event.Type)
		}
		if event.Member.ID != "node-1" {
			t.Errorf("expected member ID node-1, got %s", event.Member.ID)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("timeout waiting for event")
	}
}

func TestMemberList_AliveCount(t *testing.T) {
	local := NewMember("local", "localhost:7000", "", "")
	ml := NewMemberList(local, nil)

	ml.Add(NewMember("node-1", "localhost:7001", "", ""))
	ml.Add(NewMember("node-2", "localhost:7002", "", ""))
	ml.MarkDead("node-1")

	if ml.AliveCount() != 2 { // local + node-2
		t.Errorf("expected 2 alive, got %d", ml.AliveCount())
	}
}
