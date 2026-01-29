// Package hash provides consistent hashing for data distribution.
package hash

import (
	"fmt"
	"hash/fnv"
	"sort"
	"sync"
)

const (
	// DefaultVirtualNodes is the default number of virtual nodes per physical node.
	DefaultVirtualNodes = 150
)

// Node represents a physical node in the cluster.
type Node struct {
	ID   string
	Addr string
}

// String returns the node identifier.
func (n Node) String() string {
	return n.ID
}

// Ring is a consistent hash ring for distributing keys across nodes.
type Ring struct {
	mu         sync.RWMutex
	vnodes     int                 // virtual nodes per physical node
	ring       []uint64            // sorted hash values
	hashToNode map[uint64]Node     // hash -> physical node
	nodes      map[string]Node     // nodeID -> node
	nodeHashes map[string][]uint64 // nodeID -> list of hashes
}

// NewRing creates a new consistent hash ring.
func NewRing(virtualNodes int) *Ring {
	if virtualNodes <= 0 {
		virtualNodes = DefaultVirtualNodes
	}
	return &Ring{
		vnodes:     virtualNodes,
		ring:       make([]uint64, 0),
		hashToNode: make(map[uint64]Node),
		nodes:      make(map[string]Node),
		nodeHashes: make(map[string][]uint64),
	}
}

// AddNode adds a node to the ring with virtual nodes.
func (r *Ring) AddNode(node Node) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.nodes[node.ID]; exists {
		return // node already exists
	}

	r.nodes[node.ID] = node
	hashes := make([]uint64, 0, r.vnodes)

	for i := 0; i < r.vnodes; i++ {
		hash := r.hashVNode(node.ID, i)
		r.ring = append(r.ring, hash)
		r.hashToNode[hash] = node
		hashes = append(hashes, hash)
	}

	r.nodeHashes[node.ID] = hashes
	sort.Slice(r.ring, func(i, j int) bool {
		return r.ring[i] < r.ring[j]
	})
}

// RemoveNode removes a node from the ring.
func (r *Ring) RemoveNode(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	hashes, exists := r.nodeHashes[nodeID]
	if !exists {
		return
	}

	// Remove hashes from the ring
	hashSet := make(map[uint64]struct{}, len(hashes))
	for _, h := range hashes {
		hashSet[h] = struct{}{}
		delete(r.hashToNode, h)
	}

	newRing := make([]uint64, 0, len(r.ring)-len(hashes))
	for _, h := range r.ring {
		if _, remove := hashSet[h]; !remove {
			newRing = append(newRing, h)
		}
	}

	r.ring = newRing
	delete(r.nodes, nodeID)
	delete(r.nodeHashes, nodeID)
}

// GetNode returns the primary node for a given key.
func (r *Ring) GetNode(key string) (Node, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.ring) == 0 {
		return Node{}, false
	}

	hash := r.hashKey(key)
	idx := r.search(hash)
	return r.hashToNode[r.ring[idx]], true
}

// GetNodes returns the primary node and replicas for a given key.
// The returned slice contains up to replicationFactor unique physical nodes.
func (r *Ring) GetNodes(key string, replicationFactor int) []Node {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.ring) == 0 || replicationFactor <= 0 {
		return nil
	}

	hash := r.hashKey(key)
	idx := r.search(hash)

	nodes := make([]Node, 0, replicationFactor)
	seen := make(map[string]struct{})

	// Walk the ring clockwise to find unique physical nodes
	for i := 0; i < len(r.ring) && len(nodes) < replicationFactor; i++ {
		nodeIdx := (idx + i) % len(r.ring)
		node := r.hashToNode[r.ring[nodeIdx]]

		if _, exists := seen[node.ID]; !exists {
			seen[node.ID] = struct{}{}
			nodes = append(nodes, node)
		}
	}

	return nodes
}

// GetNodeCount returns the number of physical nodes in the ring.
func (r *Ring) GetNodeCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.nodes)
}

// GetAllNodes returns all physical nodes in the ring.
func (r *Ring) GetAllNodes() []Node {
	r.mu.RLock()
	defer r.mu.RUnlock()

	nodes := make([]Node, 0, len(r.nodes))
	for _, node := range r.nodes {
		nodes = append(nodes, node)
	}
	return nodes
}

// HasNode checks if a node exists in the ring.
func (r *Ring) HasNode(nodeID string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, exists := r.nodes[nodeID]
	return exists
}

// GetNode returns a node by ID.
func (r *Ring) GetNodeByID(nodeID string) (Node, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	node, exists := r.nodes[nodeID]
	return node, exists
}

// IsEmpty returns true if the ring has no nodes.
func (r *Ring) IsEmpty() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.nodes) == 0
}

// search finds the index of the first hash >= target using binary search.
// If target is greater than all hashes, it wraps around to index 0.
func (r *Ring) search(target uint64) int {
	n := len(r.ring)
	if n == 0 {
		return 0
	}

	// Binary search for first element >= target
	idx := sort.Search(n, func(i int) bool {
		return r.ring[i] >= target
	})

	// Wrap around if we're past the end
	if idx == n {
		idx = 0
	}

	return idx
}

// hashKey computes the hash of a key.
func (r *Ring) hashKey(key string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(key))
	return h.Sum64()
}

// hashVNode computes a hash for a virtual node.
// Uses a different mixing strategy to spread vnodes more evenly.
func (r *Ring) hashVNode(nodeID string, vnode int) uint64 {
	// Use multiple rounds of hashing to get better distribution
	h := fnv.New64a()
	h.Write([]byte(nodeID))
	base := h.Sum64()

	// Mix the vnode number into the hash
	// This spreads vnodes more evenly across the ring
	result := base ^ (uint64(vnode) * 0x9e3779b97f4a7c15) // golden ratio constant
	result ^= result >> 33
	result *= 0xff51afd7ed558ccd
	result ^= result >> 33
	result *= 0xc4ceb9fe1a85ec53
	result ^= result >> 33

	return result
}

// Movement represents a key movement during rebalancing.
type Movement struct {
	KeyHash  uint64
	FromNode string
	ToNode   string
}

// GetMovements calculates what keys would move if we transition from oldRing to this ring.
// This is used for rebalancing analysis.
func (r *Ring) GetMovements(oldRing *Ring) []Movement {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if oldRing == nil {
		return nil
	}

	oldRing.mu.RLock()
	defer oldRing.mu.RUnlock()

	var movements []Movement

	// For each hash position in the old ring, check if the owner changed
	for _, hash := range oldRing.ring {
		oldIdx := oldRing.search(hash)
		oldNode := oldRing.hashToNode[oldRing.ring[oldIdx]]

		if len(r.ring) == 0 {
			movements = append(movements, Movement{
				KeyHash:  hash,
				FromNode: oldNode.ID,
				ToNode:   "",
			})
			continue
		}

		newIdx := r.search(hash)
		newNode := r.hashToNode[r.ring[newIdx]]

		if oldNode.ID != newNode.ID {
			movements = append(movements, Movement{
				KeyHash:  hash,
				FromNode: oldNode.ID,
				ToNode:   newNode.ID,
			})
		}
	}

	return movements
}

// KeyDistribution returns the distribution of keys across nodes.
// It samples numSamples random keys and returns the count per node.
func (r *Ring) KeyDistribution(numSamples int) map[string]int {
	r.mu.RLock()
	defer r.mu.RUnlock()

	dist := make(map[string]int)
	if len(r.ring) == 0 {
		return dist
	}

	for i := 0; i < numSamples; i++ {
		key := fmt.Sprintf("sample-key-%d", i)
		hash := r.hashKey(key)
		idx := r.search(hash)
		node := r.hashToNode[r.ring[idx]]
		dist[node.ID]++
	}

	return dist
}

// DistributionStats returns statistics about key distribution.
type DistributionStats struct {
	NodeCount int
	Mean      float64
	StdDev    float64
	Min       int
	Max       int
	Variance  float64
}

// GetDistributionStats samples keys and returns distribution statistics.
func (r *Ring) GetDistributionStats(numSamples int) DistributionStats {
	dist := r.KeyDistribution(numSamples)

	if len(dist) == 0 {
		return DistributionStats{}
	}

	// Calculate statistics
	var sum, min, max int
	first := true
	for _, count := range dist {
		sum += count
		if first {
			min, max = count, count
			first = false
		} else {
			if count < min {
				min = count
			}
			if count > max {
				max = count
			}
		}
	}

	mean := float64(sum) / float64(len(dist))

	var variance float64
	for _, count := range dist {
		diff := float64(count) - mean
		variance += diff * diff
	}
	variance /= float64(len(dist))

	return DistributionStats{
		NodeCount: len(dist),
		Mean:      mean,
		StdDev:    sqrt(variance),
		Min:       min,
		Max:       max,
		Variance:  variance,
	}
}

// sqrt computes square root using Newton's method.
func sqrt(x float64) float64 {
	if x <= 0 {
		return 0
	}
	z := x
	for i := 0; i < 10; i++ {
		z = (z + x/z) / 2
	}
	return z
}
