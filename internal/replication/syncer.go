package replication

import (
	"context"
	"log/slog"
	"math/rand"
	"sync"
	"time"

	"github.com/aminshahid573/distributed-cache/internal/cache"
)

// SyncTransport defines the interface for synchronization.
type SyncTransport interface {
	Sync(ctx context.Context, addr string, keys []string) ([]SyncItem, error)
}

// Syncer manages anti-entropy repair (active sync).
type Syncer struct {
	config    Config
	store     *cache.Store
	transport SyncTransport
	peers     func() []string // function to get list of peer addresses
	logger    *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewSyncer creates a new Syncer.
func NewSyncer(config Config, store *cache.Store, transport SyncTransport, peers func() []string, logger *slog.Logger) *Syncer {
	if logger == nil {
		logger = slog.Default()
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &Syncer{
		config:    config,
		store:     store,
		transport: transport,
		peers:     peers,
		logger:    logger,
		ctx:       ctx,
		cancel:    cancel,
	}
}

// Start starts the sync loop.
func (s *Syncer) Start() {
	s.wg.Add(1)
	go s.run()
	s.logger.Info("syncer started")
}

// Stop stops the syncer.
func (s *Syncer) Stop() {
	s.cancel()
	s.wg.Wait()
	s.logger.Info("syncer stopped")
}

func (s *Syncer) run() {
	defer s.wg.Done()

	// Sync interval (could be configurable, using 30s for now)
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			s.sync()
		}
	}
}

func (s *Syncer) sync() {
	peers := s.peers()
	if len(peers) == 0 {
		return
	}

	// Pick a random peer
	peer := peers[rand.Intn(len(peers))]

	// For v1, we'll implement a simple random key check
	// Pick random keys from local store
	// In a real system, we'd use Merkle trees or similar
	keys := s.store.Keys("*", 100) // check 100 keys
	if len(keys) == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()

	s.logger.Debug("syncing with peer", slog.String("peer", peer), slog.Int("keys", len(keys)))

	items, err := s.transport.Sync(ctx, peer, keys)
	if err != nil {
		s.logger.Warn("sync failed", slog.String("peer", peer), slog.String("error", err.Error()))
		return
	}

	// Compare and update
	for _, item := range items {
		// We use SetReplica to handle LWW
		updated, err := s.store.SetReplica(ctx, item.Key, item.Value, item.Version, item.TTL)
		if err != nil {
			s.logger.Error("failed to apply sync item", slog.String("key", item.Key), slog.String("error", err.Error()))
			continue
		}
		if updated {
			s.logger.Debug("repaired key from peer", slog.String("key", item.Key), slog.String("peer", peer))
		}
	}
}
