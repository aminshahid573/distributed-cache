package cache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aminshahid573/distributed-cache/internal/eviction"
	"github.com/aminshahid573/distributed-cache/internal/metrics"
)

// Common errors returned by the cache store.
var (
	ErrKeyNotFound     = errors.New("key not found")
	ErrKeyExpired      = errors.New("key expired")
	ErrStoreClosed     = errors.New("store is closed")
	ErrVersionMismatch = errors.New("version mismatch")
)

// Entry represents a value in the cache with its metadata.
type Entry struct {
	Key         string
	Value       []byte
	Size        int64
	TTL         time.Duration
	ExpiresAt   time.Time
	CreatedAt   time.Time
	AccessedAt  time.Time
	AccessCount uint64
	Version     uint64
}

// IsExpired returns true if the entry has expired.
func (e *Entry) IsExpired() bool {
	if e.ExpiresAt.IsZero() {
		return false
	}
	return time.Now().After(e.ExpiresAt)
}

// TTLRemaining returns the remaining TTL duration.
// Returns -1 if no TTL is set, 0 if expired.
func (e *Entry) TTLRemaining() time.Duration {
	if e.ExpiresAt.IsZero() {
		return -1
	}
	remaining := time.Until(e.ExpiresAt)
	if remaining < 0 {
		return 0
	}
	return remaining
}

// Clone creates a copy of the entry with a copied value slice.
func (e *Entry) Clone() *Entry {
	clone := *e
	clone.Value = make([]byte, len(e.Value))
	copy(clone.Value, e.Value)
	return &clone
}

// Shard is a single partition of the cache store.
type Shard struct {
	mu        sync.RWMutex
	items     map[string]*Entry
	eviction  eviction.Evictor
	sizeBytes int64
	version   uint64
}

// StoreStats represents cache statistics.
type StoreStats struct {
	Entries        int64
	SizeBytes      int64
	MaxMemoryBytes int64
	Hits           int64
	Misses         int64
	Evictions      int64
	Expirations    int64
	Sets           int64
	Deletes        int64
	HitRatio       float64
}

// Config holds cache store configuration.
type Config struct {
	MaxMemoryBytes  int64
	ShardCount      int
	EvictionPolicy  string // "lru" or "lfu"
	CleanupInterval time.Duration
	DefaultTTL      time.Duration
}

// DefaultConfig returns a default configuration.
func DefaultConfig() Config {
	return Config{
		MaxMemoryBytes:  1 << 30, // 1GB
		ShardCount:      256,
		EvictionPolicy:  "lru",
		CleanupInterval: time.Second,
		DefaultTTL:      0,
	}
}

// Store is the sharded cache store.
type Store struct {
	shards []*Shard
	config Config

	// Atomic counters for stats
	hits        atomic.Int64
	misses      atomic.Int64
	evictions   atomic.Int64
	expirations atomic.Int64
	sets        atomic.Int64
	deletes     atomic.Int64

	closed  atomic.Bool
	closeCh chan struct{}
	wg      sync.WaitGroup
}

// NewStore creates a new sharded cache store.
func NewStore(cfg Config) *Store {
	if cfg.ShardCount <= 0 {
		cfg.ShardCount = 256
	}
	if cfg.CleanupInterval <= 0 {
		cfg.CleanupInterval = time.Second
	}

	s := &Store{
		shards:  make([]*Shard, cfg.ShardCount),
		config:  cfg,
		closeCh: make(chan struct{}),
	}

	for i := 0; i < cfg.ShardCount; i++ {
		var evictor eviction.Evictor
		if cfg.EvictionPolicy == "lfu" {
			evictor = eviction.NewLFU()
		} else {
			evictor = eviction.NewLRU()
		}

		s.shards[i] = &Shard{
			items:    make(map[string]*Entry),
			eviction: evictor,
		}
	}

	s.wg.Add(1)
	go s.activeCleanup()

	return s
}

// Get retrieves a value from the cache.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool) {
	if s.closed.Load() {
		return nil, false
	}

	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	entry, ok := shard.items[key]
	if !ok {
		s.misses.Add(1)
		metrics.CacheMissesTotal.Inc()
		metrics.CacheOperationsTotal.WithLabelValues("get", "miss").Inc()
		return nil, false
	}

	if entry.IsExpired() {
		s.deleteEntryLocked(shard, key)
		s.misses.Add(1)
		s.expirations.Add(1)
		metrics.CacheMissesTotal.Inc()
		metrics.CacheOperationsTotal.WithLabelValues("get", "miss_expired").Inc()
		return nil, false
	}

	entry.AccessedAt = time.Now()
	entry.AccessCount++
	shard.eviction.OnAccess(key)

	s.hits.Add(1)
	metrics.CacheHitsTotal.Inc()
	metrics.CacheOperationsTotal.WithLabelValues("get", "hit").Inc()

	// Return a copy of the value to prevent mutation
	result := make([]byte, len(entry.Value))
	copy(result, entry.Value)
	return result, true
}

// GetEntry retrieves the full entry from the cache.
func (s *Store) GetEntry(ctx context.Context, key string) (*Entry, error) {
	if s.closed.Load() {
		return nil, ErrStoreClosed
	}

	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	entry, ok := shard.items[key]
	if !ok {
		s.misses.Add(1)
		return nil, ErrKeyNotFound
	}

	if entry.IsExpired() {
		s.deleteEntryLocked(shard, key)
		s.misses.Add(1)
		s.expirations.Add(1)
		return nil, ErrKeyExpired
	}

	entry.AccessedAt = time.Now()
	entry.AccessCount++
	shard.eviction.OnAccess(key)

	s.hits.Add(1)
	return entry.Clone(), nil
}

// Set stores a value in the cache.
func (s *Store) Set(ctx context.Context, key string, value []byte, ttl time.Duration) (uint64, error) {
	if s.closed.Load() {
		return 0, ErrStoreClosed
	}

	// Apply default TTL if not specified
	if ttl == 0 && s.config.DefaultTTL > 0 {
		ttl = s.config.DefaultTTL
	}

	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	size := estimateEntrySize(key, value)

	// If entry exists, update it
	if entry, ok := shard.items[key]; ok {
		s.updateEntryLocked(shard, entry, value, size, ttl)
		s.sets.Add(1)
		metrics.CacheOperationsTotal.WithLabelValues("set", "success").Inc()
		return entry.Version, nil
	}

	// Evict items if we're over the memory limit
	s.ensureCapacityLocked(shard, size)

	now := time.Now()
	var expiresAt time.Time
	if ttl > 0 {
		expiresAt = now.Add(ttl)
	}

	// Make a copy of the value
	valueCopy := make([]byte, len(value))
	copy(valueCopy, value)

	shard.version++
	entry := &Entry{
		Key:         key,
		Value:       valueCopy,
		Size:        size,
		TTL:         ttl,
		ExpiresAt:   expiresAt,
		CreatedAt:   now,
		AccessedAt:  now,
		AccessCount: 1,
		Version:     shard.version,
	}

	shard.items[key] = entry
	shard.eviction.OnAdd(key, size)
	shard.sizeBytes += size
	s.sets.Add(1)
	metrics.CacheOperationsTotal.WithLabelValues("set", "success").Inc()
	metrics.CacheEntriesTotal.Inc()
	metrics.CacheMemoryBytes.Add(float64(size))

	return entry.Version, nil
}

// SetWithVersion stores a value with a specific version (for CAS operations).
func (s *Store) SetWithVersion(ctx context.Context, key string, value []byte, ttl time.Duration, expectedVersion uint64) (uint64, error) {
	if s.closed.Load() {
		return 0, ErrStoreClosed
	}

	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	if expectedVersion > 0 {
		entry, ok := shard.items[key]
		if !ok {
			return 0, ErrKeyNotFound
		}
		if entry.Version != expectedVersion {
			return 0, ErrVersionMismatch
		}
	}

	size := estimateEntrySize(key, value)

	if entry, ok := shard.items[key]; ok {
		s.updateEntryLocked(shard, entry, value, size, ttl)
		s.sets.Add(1)
		metrics.CacheOperationsTotal.WithLabelValues("set_cas", "success").Inc()
		return entry.Version, nil
	}

	s.ensureCapacityLocked(shard, size)

	now := time.Now()
	var expiresAt time.Time
	if ttl > 0 {
		expiresAt = now.Add(ttl)
	}

	valueCopy := make([]byte, len(value))
	copy(valueCopy, value)

	shard.version++
	entry := &Entry{
		Key:         key,
		Value:       valueCopy,
		Size:        size,
		TTL:         ttl,
		ExpiresAt:   expiresAt,
		CreatedAt:   now,
		AccessedAt:  now,
		AccessCount: 1,
		Version:     shard.version,
	}

	shard.items[key] = entry
	shard.eviction.OnAdd(key, size)
	shard.sizeBytes += size
	s.sets.Add(1)
	metrics.CacheOperationsTotal.WithLabelValues("set_cas", "success").Inc()
	metrics.CacheEntriesTotal.Inc()
	metrics.CacheMemoryBytes.Add(float64(size))

	return entry.Version, nil
}

// SetReplica sets a value with a specific version (used for replication).
// It implements Last-Writer-Wins (LWW) conflict resolution.
func (s *Store) SetReplica(ctx context.Context, key string, value []byte, version uint64, ttl time.Duration) (bool, error) {
	if s.closed.Load() {
		return false, ErrStoreClosed
	}

	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	// Check LWW
	if entry, ok := shard.items[key]; ok {
		if version <= entry.Version {
			// Stale update, ignore
			return false, nil
		}
	}

	size := estimateEntrySize(key, value)

	if entry, ok := shard.items[key]; ok {
		s.updateEntryLocked(shard, entry, value, size, ttl)
		// Override version with the replicated version
		entry.Version = version
		s.sets.Add(1)
		metrics.CacheOperationsTotal.WithLabelValues("set_replica", "success").Inc()
		return true, nil
	}

	s.ensureCapacityLocked(shard, size)

	now := time.Now()
	var expiresAt time.Time
	if ttl > 0 {
		expiresAt = now.Add(ttl)
	}

	valueCopy := make([]byte, len(value))
	copy(valueCopy, value)

	entry := &Entry{
		Key:         key,
		Value:       valueCopy,
		Size:        size,
		TTL:         ttl,
		ExpiresAt:   expiresAt,
		CreatedAt:   now,
		AccessedAt:  now,
		AccessCount: 1,
		Version:     version,
	}

	shard.items[key] = entry
	shard.eviction.OnAdd(key, size)
	shard.sizeBytes += size
	s.sets.Add(1)
	metrics.CacheOperationsTotal.WithLabelValues("set_replica", "success").Inc()
	metrics.CacheEntriesTotal.Inc()
	metrics.CacheMemoryBytes.Add(float64(size))

	// Update shard version to be at least this version to avoid conflicts with local writes
	if version > shard.version {
		shard.version = version
	}

	return true, nil
}

// Delete removes an entry from the cache.
func (s *Store) Delete(ctx context.Context, key string) bool {
	if s.closed.Load() {
		return false
	}

	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	deleted := s.deleteEntryLocked(shard, key)
	if deleted {
		s.deletes.Add(1)
		metrics.CacheOperationsTotal.WithLabelValues("delete", "success").Inc()
	} else {
		metrics.CacheOperationsTotal.WithLabelValues("delete", "not_found").Inc()
	}
	return deleted
}

// Exists checks if a key exists and is not expired.
func (s *Store) Exists(ctx context.Context, key string) bool {
	if s.closed.Load() {
		return false
	}

	shard := s.getShard(key)
	shard.mu.RLock()
	entry, ok := shard.items[key]
	shard.mu.RUnlock()

	if !ok {
		return false
	}

	if entry.IsExpired() {
		// Lazily delete expired entry
		shard.mu.Lock()
		if e, exists := shard.items[key]; exists && e.IsExpired() {
			s.deleteEntryLocked(shard, key)
			s.expirations.Add(1)
		}
		shard.mu.Unlock()
		return false
	}

	return true
}

// MGet retrieves multiple values by keys.
func (s *Store) MGet(ctx context.Context, keys []string) map[string][]byte {
	result := make(map[string][]byte, len(keys))
	for _, key := range keys {
		if value, ok := s.Get(ctx, key); ok {
			result[key] = value
		}
	}
	return result
}

// MSet stores multiple key-value pairs.
func (s *Store) MSet(ctx context.Context, items map[string][]byte, ttl time.Duration) error {
	for key, value := range items {
		if _, err := s.Set(ctx, key, value, ttl); err != nil {
			return err
		}
	}
	return nil
}

// Keys returns keys matching a pattern with limit.
func (s *Store) Keys(pattern string, limit int) []string {
	if s.closed.Load() {
		return nil
	}

	var keys []string
	for _, shard := range s.shards {
		shard.mu.RLock()
		for key, entry := range shard.items {
			if entry.IsExpired() {
				continue
			}
			if matchPattern(pattern, key) {
				keys = append(keys, key)
				if limit > 0 && len(keys) >= limit {
					shard.mu.RUnlock()
					return keys
				}
			}
		}
		shard.mu.RUnlock()
	}
	return keys
}

// Clear removes all entries from the cache.
func (s *Store) Clear() {
	for _, shard := range s.shards {
		shard.mu.Lock()
		shard.items = make(map[string]*Entry)
		shard.sizeBytes = 0
		if lru, ok := shard.eviction.(*eviction.LRU); ok {
			*lru = *eviction.NewLRU()
		} else if lfu, ok := shard.eviction.(*eviction.LFU); ok {
			*lfu = *eviction.NewLFU()
		}
		shard.mu.Unlock()
	}
}

// Close stops the background cleanup and releases resources.
func (s *Store) Close() error {
	if s.closed.Swap(true) {
		return nil // already closed
	}
	close(s.closeCh)
	s.wg.Wait()
	return nil
}

// Stats returns cache statistics.
func (s *Store) Stats() StoreStats {
	var entries, sizeBytes int64
	for _, shard := range s.shards {
		shard.mu.RLock()
		entries += int64(len(shard.items))
		sizeBytes += shard.sizeBytes
		shard.mu.RUnlock()
	}

	hits := s.hits.Load()
	misses := s.misses.Load()
	var hitRatio float64
	if total := hits + misses; total > 0 {
		hitRatio = float64(hits) / float64(total)
	}

	return StoreStats{
		Entries:        entries,
		SizeBytes:      sizeBytes,
		MaxMemoryBytes: s.config.MaxMemoryBytes,
		Hits:           hits,
		Misses:         misses,
		Evictions:      s.evictions.Load(),
		Expirations:    s.expirations.Load(),
		Sets:           s.sets.Load(),
		Deletes:        s.deletes.Load(),
		HitRatio:       hitRatio,
	}
}

// MemoryUsage returns the current memory usage in bytes.
func (s *Store) MemoryUsage() int64 {
	var total int64
	for _, shard := range s.shards {
		shard.mu.RLock()
		total += shard.sizeBytes
		shard.mu.RUnlock()
	}
	return total
}

// EntryCount returns the total number of entries.
func (s *Store) EntryCount() int64 {
	var total int64
	for _, shard := range s.shards {
		shard.mu.RLock()
		total += int64(len(shard.items))
		shard.mu.RUnlock()
	}
	return total
}

func (s *Store) getShard(key string) *Shard {
	hash := fnvHash(key)
	return s.shards[hash%uint64(len(s.shards))]
}

func (s *Store) updateEntryLocked(shard *Shard, entry *Entry, value []byte, size int64, ttl time.Duration) {
	shard.sizeBytes -= entry.Size

	// Make a copy of the value
	valueCopy := make([]byte, len(value))
	copy(valueCopy, value)

	// Update metrics for size change
	metrics.CacheMemoryBytes.Sub(float64(entry.Size))
	metrics.CacheMemoryBytes.Add(float64(size))

	entry.Value = valueCopy
	entry.Size = size
	entry.TTL = ttl
	shard.version++
	entry.Version = shard.version
	entry.AccessedAt = time.Now()
	entry.AccessCount++

	if ttl > 0 {
		entry.ExpiresAt = entry.AccessedAt.Add(ttl)
	} else {
		entry.ExpiresAt = time.Time{}
	}

	shard.sizeBytes += size
	shard.eviction.OnAccess(entry.Key)

	// Check capacity again after update as size might have increased
	s.ensureCapacityLocked(shard, 0)
}

func (s *Store) deleteEntryLocked(shard *Shard, key string) bool {
	entry, ok := shard.items[key]
	if !ok {
		return false
	}

	delete(shard.items, key)
	shard.eviction.OnDelete(key)
	shard.sizeBytes -= entry.Size
	metrics.CacheEntriesTotal.Dec()
	metrics.CacheMemoryBytes.Sub(float64(entry.Size))
	return true
}

func (s *Store) ensureCapacityLocked(shard *Shard, nextSize int64) {
	if s.config.MaxMemoryBytes <= 0 {
		return
	}

	maxShardSize := s.config.MaxMemoryBytes / int64(len(s.shards))

	for shard.sizeBytes+nextSize > maxShardSize {
		if key, ok := shard.eviction.Evict(); ok {
			s.deleteEntryLocked(shard, key)
			s.evictions.Add(1)
			metrics.CacheEvictionsTotal.WithLabelValues("capacity").Inc()
		} else {
			break
		}
	}
}

func (s *Store) activeCleanup() {
	defer s.wg.Done()
	ticker := time.NewTicker(s.config.CleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.closeCh:
			return
		case <-ticker.C:
			s.performCleanup()
		}
	}
}

func (s *Store) performCleanup() {
	for _, shard := range s.shards {
		s.cleanupShard(shard)
	}
}

func (s *Store) cleanupShard(shard *Shard) {
	shard.mu.Lock()
	defer shard.mu.Unlock()

	count := 0
	maxScan := 20 // Max keys to scan per shard per tick
	expiredCount := 0

	for key, entry := range shard.items {
		if entry.IsExpired() {
			s.deleteEntryLocked(shard, key)
			s.expirations.Add(1)
			expiredCount++
		}
		count++
		if count >= maxScan {
			break
		}
	}

	// If more than 25% were expired, schedule another cleanup
	if expiredCount > maxScan/4 {
		go func() {
			time.Sleep(10 * time.Millisecond)
			s.cleanupShard(shard)
		}()
	}
}

func estimateEntrySize(key string, value []byte) int64 {
	// Key: string header (16 bytes) + len(key)
	// Value: slice header (24 bytes) + len(value)
	// Entry struct overhead: ~128 bytes
	// Map bucket overhead: ~8 bytes per entry
	const overhead = 176
	return int64(len(key) + len(value) + overhead)
}

// fnvHash is a simple FNV-1a hash for sharding.
func fnvHash(s string) uint64 {
	var h uint64 = 14695981039346656037
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

// matchPattern matches a key against a glob pattern.
// Supports * as wildcard.
func matchPattern(pattern, key string) bool {
	if pattern == "" || pattern == "*" {
		return true
	}

	pi, ki := 0, 0
	var starIdx, matchIdx int = -1, 0

	for ki < len(key) {
		if pi < len(pattern) && (pattern[pi] == key[ki] || pattern[pi] == '?') {
			pi++
			ki++
		} else if pi < len(pattern) && pattern[pi] == '*' {
			starIdx = pi
			matchIdx = ki
			pi++
		} else if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			ki = matchIdx
		} else {
			return false
		}
	}

	for pi < len(pattern) && pattern[pi] == '*' {
		pi++
	}

	return pi == len(pattern)
}
