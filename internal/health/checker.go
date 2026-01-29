package health

import (
	"context"
	"fmt"
	"sync"

	"github.com/aminshahid573/distributed-cache/internal/cache"
	"github.com/aminshahid573/distributed-cache/internal/cluster"
	"github.com/aminshahid573/distributed-cache/internal/replication"
)

// Check is a function that returns the health status of a component.
type Check func(ctx context.Context) error

// Status represents the health status of the system.
type Status struct {
	Status  string            `json:"status"` // "healthy", "degraded", "unhealthy"
	Details map[string]string `json:"details,omitempty"`
}

// Checker manages health checks.
type Checker struct {
	store      *cache.Store
	cluster    *cluster.Cluster
	replicator *replication.Replicator
	mu         sync.RWMutex
}

// NewChecker creates a new health checker.
func NewChecker(store *cache.Store, cluster *cluster.Cluster, replicator *replication.Replicator) *Checker {
	return &Checker{
		store:      store,
		cluster:    cluster,
		replicator: replicator,
	}
}

// CheckLiveness checks if the process is alive (basic).
func (c *Checker) CheckLiveness(ctx context.Context) Status {
	return Status{Status: "healthy"}
}

// CheckReadiness checks if the node is ready to accept traffic.
func (c *Checker) CheckReadiness(ctx context.Context) Status {
	details := make(map[string]string)
	status := "healthy"

	// 1. Check Store
	// We could check if store is closed or under extreme memory pressure
	stats := c.store.Stats()
	if stats.MaxMemoryBytes > 0 && float64(stats.SizeBytes)/float64(stats.MaxMemoryBytes) > 0.95 {
		status = "degraded"
		details["store"] = "memory pressure > 95%"
	} else {
		details["store"] = "ok"
	}

	// 2. Check Cluster
	// Check if we are connected to peers (if seeds are configured)
	// This is tricky for a single node cluster, but we can check if memberlist is running
	if c.cluster.Members().AliveCount() == 0 {
		// Even single node has itself as alive
		status = "unhealthy"
		details["cluster"] = "no alive members"
	} else {
		details["cluster"] = fmt.Sprintf("%d members alive", c.cluster.Members().AliveCount())
	}

	// 3. Check Replication
	// Check queue size
	repStats := c.replicator.Stats()
	if repStats.QueueSize > 5000 { // Arbitrary threshold
		status = "degraded"
		details["replication"] = fmt.Sprintf("queue size high: %d", repStats.QueueSize)
	} else {
		details["replication"] = "ok"
	}

	return Status{
		Status:  status,
		Details: details,
	}
}
