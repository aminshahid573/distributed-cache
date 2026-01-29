package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// Cache Operations
	CacheOperationsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cache_operations_total",
			Help: "The total number of cache operations",
		},
		[]string{"operation", "status"},
	)

	CacheOperationDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "cache_operation_duration_seconds",
			Help:    "Duration of cache operations",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"operation"},
	)

	CacheHitsTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "cache_hits_total",
			Help: "The total number of cache hits",
		},
	)

	CacheMissesTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "cache_misses_total",
			Help: "The total number of cache misses",
		},
	)

	// Memory
	CacheMemoryBytes = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "cache_memory_bytes",
			Help: "Current memory usage in bytes",
		},
	)

	CacheEntriesTotal = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "cache_entries_total",
			Help: "Current number of cache entries",
		},
	)

	CacheEvictionsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cache_evictions_total",
			Help: "Total number of evictions",
		},
		[]string{"reason"},
	)

	// Replication
	ReplicationQueueSize = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "cache_replication_queue_size",
			Help: "Current size of the replication queue",
		},
	)

	ReplicationLag = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "cache_replication_lag_seconds",
			Help: "Current replication lag in seconds",
		},
	)

	ReplicationErrors = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "cache_replication_errors_total",
			Help: "Total number of replication errors",
		},
	)

	// Cluster
	ClusterNodesTotal = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "cache_cluster_nodes_total",
			Help: "Total number of nodes in the cluster by state",
		},
		[]string{"state"},
	)
)
