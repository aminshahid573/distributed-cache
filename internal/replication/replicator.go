package replication

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aminshahid573/distributed-cache/internal/metrics"
)

// EventType is the type of replication event.
type EventType int

const (
	// EventSet indicates a set operation.
	EventSet EventType = iota
	// EventDelete indicates a delete operation.
	EventDelete
)

// String returns the string representation of the event type.
func (t EventType) String() string {
	switch t {
	case EventSet:
		return "SET"
	case EventDelete:
		return "DELETE"
	default:
		return "UNKNOWN"
	}
}

// ReplicationEvent represents an operation to be replicated.
type ReplicationEvent struct {
	Type      EventType
	Key       string
	Value     []byte
	Version   uint64
	TTL       time.Duration
	Target    string // NodeID to replicate to
	Timestamp time.Time
}

// SyncItem represents a single item for synchronization.
type SyncItem struct {
	Key     string
	Value   []byte
	Version uint64
	TTL     time.Duration
}

// Transport defines the interface for sending replication events.
type Transport interface {
	// Replicate sends an event to a target node.
	Replicate(ctx context.Context, targetID string, event ReplicationEvent) error
}

// Config holds replicator configuration.
type Config struct {
	QueueSize     int
	WorkerCount   int
	RetryAttempts int
	RetryDelay    time.Duration
	Logger        *slog.Logger
}

// DefaultConfig returns a default configuration.
func DefaultConfig() Config {
	return Config{
		QueueSize:     10000,
		WorkerCount:   10,
		RetryAttempts: 3,
		RetryDelay:    100 * time.Millisecond,
	}
}

// Replicator manages async replication.
type Replicator struct {
	config    Config
	transport Transport
	queue     chan ReplicationEvent
	logger    *slog.Logger

	// Stats
	queueSize atomic.Int64
	errors    atomic.Int64
	lag       atomic.Int64 // approximate lag in milliseconds

	// Lifecycle
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewReplicator creates a new replicator.
func NewReplicator(config Config, transport Transport) *Replicator {
	if config.Logger == nil {
		config.Logger = slog.Default()
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &Replicator{
		config:    config,
		transport: transport,
		queue:     make(chan ReplicationEvent, config.QueueSize),
		logger:    config.Logger,
		ctx:       ctx,
		cancel:    cancel,
	}
}

// Start starts the replication workers.
func (r *Replicator) Start() {
	for i := 0; i < r.config.WorkerCount; i++ {
		r.wg.Add(1)
		go r.worker(i)
	}
	r.logger.Info("replicator started",
		slog.Int("workers", r.config.WorkerCount),
		slog.Int("queue_size", r.config.QueueSize),
	)
}

// Stop stops the replicator.
func (r *Replicator) Stop() {
	r.cancel()
	r.wg.Wait()
	close(r.queue)
	r.logger.Info("replicator stopped")
}

// Queue adds an event to the replication queue.
func (r *Replicator) Queue(event ReplicationEvent) error {
	select {
	case r.queue <- event:
		r.queueSize.Add(1)
		metrics.ReplicationQueueSize.Inc()
		return nil
	default:
		r.errors.Add(1)
		metrics.ReplicationErrors.Inc()
		return errors.New("replication queue full")
	}
}

func (r *Replicator) worker(id int) {
	defer r.wg.Done()

	for {
		select {
		case <-r.ctx.Done():
			return
		case event := <-r.queue:
			r.queueSize.Add(-1)
			metrics.ReplicationQueueSize.Dec()
			r.processEvent(event)
		}
	}
}

func (r *Replicator) processEvent(event ReplicationEvent) {
	// Calculate lag
	lag := time.Since(event.Timestamp).Milliseconds()
	r.lag.Store(lag)
	metrics.ReplicationLag.Set(float64(lag) / 1000.0) // Convert ms to seconds

	var err error
	for i := 0; i <= r.config.RetryAttempts; i++ {
		if i > 0 {
			time.Sleep(r.config.RetryDelay)
		}

		ctx, cancel := context.WithTimeout(r.ctx, 5*time.Second)
		err = r.transport.Replicate(ctx, event.Target, event)
		cancel()

		if err == nil {
			return
		}
	}

	r.logger.Error("replication failed",
		slog.String("type", event.Type.String()),
		slog.String("key", event.Key),
		slog.String("target", event.Target),
		slog.String("error", err.Error()),
	)
	r.errors.Add(1)
	metrics.ReplicationErrors.Inc()
}

// Stats returns replication statistics.
type Stats struct {
	QueueSize int64
	Errors    int64
	Lag       int64
}

// Stats returns current statistics.
func (r *Replicator) Stats() Stats {
	return Stats{
		QueueSize: r.queueSize.Load(),
		Errors:    r.errors.Load(),
		Lag:       r.lag.Load(),
	}
}
