package hash

import (
	"fmt"
	"math"
	"testing"
)

func TestRing_AddNode(t *testing.T) {
	ring := NewRing(100)

	ring.AddNode(Node{ID: "node-1", Addr: "localhost:8001"})

	if ring.GetNodeCount() != 1 {
		t.Errorf("expected 1 node, got %d", ring.GetNodeCount())
	}

	if !ring.HasNode("node-1") {
		t.Error("expected ring to have node-1")
	}
}

func TestRing_AddDuplicateNode(t *testing.T) {
	ring := NewRing(100)

	ring.AddNode(Node{ID: "node-1", Addr: "localhost:8001"})
	ring.AddNode(Node{ID: "node-1", Addr: "localhost:8001"}) // duplicate

	if ring.GetNodeCount() != 1 {
		t.Errorf("expected 1 node after duplicate add, got %d", ring.GetNodeCount())
	}
}

func TestRing_RemoveNode(t *testing.T) {
	ring := NewRing(100)

	ring.AddNode(Node{ID: "node-1", Addr: "localhost:8001"})
	ring.AddNode(Node{ID: "node-2", Addr: "localhost:8002"})

	ring.RemoveNode("node-1")

	if ring.GetNodeCount() != 1 {
		t.Errorf("expected 1 node after removal, got %d", ring.GetNodeCount())
	}

	if ring.HasNode("node-1") {
		t.Error("expected node-1 to be removed")
	}

	if !ring.HasNode("node-2") {
		t.Error("expected node-2 to still exist")
	}
}

func TestRing_RemoveNonExistent(t *testing.T) {
	ring := NewRing(100)

	ring.AddNode(Node{ID: "node-1", Addr: "localhost:8001"})
	ring.RemoveNode("node-nonexistent") // should not panic

	if ring.GetNodeCount() != 1 {
		t.Errorf("expected 1 node, got %d", ring.GetNodeCount())
	}
}

func TestRing_GetNode(t *testing.T) {
	ring := NewRing(100)

	ring.AddNode(Node{ID: "node-1", Addr: "localhost:8001"})
	ring.AddNode(Node{ID: "node-2", Addr: "localhost:8002"})
	ring.AddNode(Node{ID: "node-3", Addr: "localhost:8003"})

	node, ok := ring.GetNode("my-key")
	if !ok {
		t.Fatal("expected to get a node")
	}

	if node.ID == "" {
		t.Error("expected node to have an ID")
	}
}

func TestRing_GetNodeEmpty(t *testing.T) {
	ring := NewRing(100)

	_, ok := ring.GetNode("my-key")
	if ok {
		t.Error("expected no node from empty ring")
	}
}

func TestRing_GetNodeConsistency(t *testing.T) {
	ring := NewRing(100)

	ring.AddNode(Node{ID: "node-1", Addr: "localhost:8001"})
	ring.AddNode(Node{ID: "node-2", Addr: "localhost:8002"})
	ring.AddNode(Node{ID: "node-3", Addr: "localhost:8003"})

	// Same key should always return same node
	key := "consistent-key"
	node1, _ := ring.GetNode(key)

	for i := 0; i < 100; i++ {
		node, _ := ring.GetNode(key)
		if node.ID != node1.ID {
			t.Errorf("inconsistent node for key: got %s, expected %s", node.ID, node1.ID)
		}
	}
}

func TestRing_GetNodes(t *testing.T) {
	ring := NewRing(100)

	ring.AddNode(Node{ID: "node-1", Addr: "localhost:8001"})
	ring.AddNode(Node{ID: "node-2", Addr: "localhost:8002"})
	ring.AddNode(Node{ID: "node-3", Addr: "localhost:8003"})

	nodes := ring.GetNodes("my-key", 2)

	if len(nodes) != 2 {
		t.Errorf("expected 2 nodes, got %d", len(nodes))
	}

	// Nodes should be unique
	if nodes[0].ID == nodes[1].ID {
		t.Error("expected unique nodes")
	}
}

func TestRing_GetNodesMoreThanAvailable(t *testing.T) {
	ring := NewRing(100)

	ring.AddNode(Node{ID: "node-1", Addr: "localhost:8001"})
	ring.AddNode(Node{ID: "node-2", Addr: "localhost:8002"})

	// Request 5 replicas but only 2 nodes exist
	nodes := ring.GetNodes("my-key", 5)

	if len(nodes) != 2 {
		t.Errorf("expected 2 nodes (all available), got %d", len(nodes))
	}
}

func TestRing_GetNodesEmpty(t *testing.T) {
	ring := NewRing(100)

	nodes := ring.GetNodes("my-key", 3)

	if len(nodes) != 0 {
		t.Errorf("expected 0 nodes from empty ring, got %d", len(nodes))
	}
}

func TestRing_GetNodesConsistency(t *testing.T) {
	ring := NewRing(100)

	ring.AddNode(Node{ID: "node-1", Addr: "localhost:8001"})
	ring.AddNode(Node{ID: "node-2", Addr: "localhost:8002"})
	ring.AddNode(Node{ID: "node-3", Addr: "localhost:8003"})

	key := "consistent-key"
	nodes1 := ring.GetNodes(key, 2)

	for i := 0; i < 100; i++ {
		nodes := ring.GetNodes(key, 2)
		if nodes[0].ID != nodes1[0].ID || nodes[1].ID != nodes1[1].ID {
			t.Error("inconsistent replica selection")
		}
	}
}

func TestRing_GetAllNodes(t *testing.T) {
	ring := NewRing(100)

	ring.AddNode(Node{ID: "node-1", Addr: "localhost:8001"})
	ring.AddNode(Node{ID: "node-2", Addr: "localhost:8002"})

	nodes := ring.GetAllNodes()

	if len(nodes) != 2 {
		t.Errorf("expected 2 nodes, got %d", len(nodes))
	}
}

func TestRing_GetNodeByID(t *testing.T) {
	ring := NewRing(100)

	ring.AddNode(Node{ID: "node-1", Addr: "localhost:8001"})

	node, ok := ring.GetNodeByID("node-1")
	if !ok {
		t.Fatal("expected to find node")
	}

	if node.Addr != "localhost:8001" {
		t.Errorf("expected addr localhost:8001, got %s", node.Addr)
	}

	_, ok = ring.GetNodeByID("nonexistent")
	if ok {
		t.Error("expected not to find nonexistent node")
	}
}

func TestRing_IsEmpty(t *testing.T) {
	ring := NewRing(100)

	if !ring.IsEmpty() {
		t.Error("expected ring to be empty")
	}

	ring.AddNode(Node{ID: "node-1", Addr: "localhost:8001"})

	if ring.IsEmpty() {
		t.Error("expected ring to not be empty")
	}
}

func TestRing_MinimalMovement(t *testing.T) {
	// Test that adding a node moves approximately 1/N keys
	ring := NewRing(150)

	// Start with 3 nodes
	ring.AddNode(Node{ID: "node-1", Addr: "localhost:8001"})
	ring.AddNode(Node{ID: "node-2", Addr: "localhost:8002"})
	ring.AddNode(Node{ID: "node-3", Addr: "localhost:8003"})

	// Record initial distribution
	numSamples := 10000
	initialOwnership := make(map[string]string, numSamples)
	for i := 0; i < numSamples; i++ {
		key := fmt.Sprintf("key-%d", i)
		node, _ := ring.GetNode(key)
		initialOwnership[key] = node.ID
	}

	// Add a 4th node
	ring.AddNode(Node{ID: "node-4", Addr: "localhost:8004"})

	// Count how many keys moved
	moved := 0
	for i := 0; i < numSamples; i++ {
		key := fmt.Sprintf("key-%d", i)
		node, _ := ring.GetNode(key)
		if node.ID != initialOwnership[key] {
			moved++
		}
	}

	// With 4 nodes, adding 1 should move approximately 1/4 = 25% of keys
	// Allow some variance (15% to 35%)
	movementRate := float64(moved) / float64(numSamples)
	expectedRate := 1.0 / 4.0
	tolerance := 0.10

	if movementRate < expectedRate-tolerance || movementRate > expectedRate+tolerance {
		t.Errorf("movement rate %.2f%% outside expected range (%.0f%% ± %.0f%%)",
			movementRate*100, expectedRate*100, tolerance*100)
	}
}

func TestRing_Distribution(t *testing.T) {
	ring := NewRing(150)

	ring.AddNode(Node{ID: "node-1", Addr: "localhost:8001"})
	ring.AddNode(Node{ID: "node-2", Addr: "localhost:8002"})
	ring.AddNode(Node{ID: "node-3", Addr: "localhost:8003"})

	stats := ring.GetDistributionStats(100000)

	// Check that distribution is reasonably uniform
	// With 3 nodes, each should get ~33333 keys
	// Allow 20% variance (consistent hashing isn't perfect)
	expectedPerNode := 100000.0 / 3.0
	allowedVariance := expectedPerNode * 0.20

	if float64(stats.Min) < expectedPerNode-allowedVariance {
		t.Errorf("min distribution %d is too low (expected ~%.0f ± %.0f)", stats.Min, expectedPerNode, allowedVariance)
	}

	if float64(stats.Max) > expectedPerNode+allowedVariance {
		t.Errorf("max distribution %d is too high (expected ~%.0f ± %.0f)", stats.Max, expectedPerNode, allowedVariance)
	}
}

func TestRing_DistributionWithVirtualNodes(t *testing.T) {
	// Test that more virtual nodes generally gives better distribution
	// Note: Coefficient of variation can still vary due to hash collisions
	tests := []struct {
		vnodes      int
		maxVariance float64 // max allowed coefficient of variation
	}{
		{10, 0.70}, // few vnodes = more variance (only 50 total vnodes for 5 nodes)
		{50, 0.30},
		{150, 0.20}, // many vnodes = less variance
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("vnodes=%d", tt.vnodes), func(t *testing.T) {
			ring := NewRing(tt.vnodes)

			for i := 1; i <= 5; i++ {
				ring.AddNode(Node{
					ID:   fmt.Sprintf("node-%d", i),
					Addr: fmt.Sprintf("localhost:800%d", i),
				})
			}

			stats := ring.GetDistributionStats(50000)

			// Coefficient of variation = stddev / mean
			cv := stats.StdDev / stats.Mean

			if cv > tt.maxVariance {
				t.Errorf("coefficient of variation %.3f exceeds max %.3f", cv, tt.maxVariance)
			}
		})
	}
}

func TestRing_KeyDistribution(t *testing.T) {
	ring := NewRing(100)

	ring.AddNode(Node{ID: "node-1", Addr: "localhost:8001"})
	ring.AddNode(Node{ID: "node-2", Addr: "localhost:8002"})

	dist := ring.KeyDistribution(1000)

	if len(dist) != 2 {
		t.Errorf("expected 2 nodes in distribution, got %d", len(dist))
	}

	total := 0
	for _, count := range dist {
		total += count
	}

	if total != 1000 {
		t.Errorf("expected 1000 total samples, got %d", total)
	}
}

func TestRing_GetMovements(t *testing.T) {
	oldRing := NewRing(100)
	oldRing.AddNode(Node{ID: "node-1", Addr: "localhost:8001"})
	oldRing.AddNode(Node{ID: "node-2", Addr: "localhost:8002"})

	newRing := NewRing(100)
	newRing.AddNode(Node{ID: "node-1", Addr: "localhost:8001"})
	newRing.AddNode(Node{ID: "node-2", Addr: "localhost:8002"})
	newRing.AddNode(Node{ID: "node-3", Addr: "localhost:8003"})

	movements := newRing.GetMovements(oldRing)

	// When adding a third node with same vnode count, approximately 1/3 of
	// the ring space should move to node-3
	// With 200 vnodes in old ring and 300 in new ring, some will move

	// Just verify the function returns valid data
	for _, m := range movements {
		if m.FromNode == "" {
			t.Error("FromNode should not be empty")
		}
	}
}

func TestNode_String(t *testing.T) {
	node := Node{ID: "test-node", Addr: "localhost:8000"}

	if node.String() != "test-node" {
		t.Errorf("expected 'test-node', got '%s'", node.String())
	}
}

func TestSqrt(t *testing.T) {
	tests := []struct {
		input    float64
		expected float64
	}{
		{0, 0},
		{1, 1},
		{4, 2},
		{9, 3},
		{100, 10},
	}

	for _, tt := range tests {
		result := sqrt(tt.input)
		if math.Abs(result-tt.expected) > 0.0001 {
			t.Errorf("sqrt(%f) = %f, expected %f", tt.input, result, tt.expected)
		}
	}
}
