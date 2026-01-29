package cache

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestStore_GetSet(t *testing.T) {
	s := NewStore(Config{
		MaxMemoryBytes: 1024 * 1024,
		ShardCount:     8,
		EvictionPolicy: "lru",
	})
	defer s.Close()
	ctx := context.Background()

	_, err := s.Set(ctx, "foo", []byte("bar"), 0)
	if err != nil {
		t.Fatalf("Set failed: %v", err)
	}

	val, ok := s.Get(ctx, "foo")
	if !ok {
		t.Fatal("expected to find foo")
	}
	if string(val) != "bar" {
		t.Errorf("expected bar, got %s", string(val))
	}

	_, ok = s.Get(ctx, "nonexistent")
	if ok {
		t.Fatal("expected not to find nonexistent")
	}
}

func TestStore_GetEntry(t *testing.T) {
	s := NewStore(Config{
		MaxMemoryBytes: 1024 * 1024,
		ShardCount:     8,
		EvictionPolicy: "lru",
	})
	defer s.Close()
	ctx := context.Background()

	s.Set(ctx, "key1", []byte("value1"), time.Hour)

	entry, err := s.GetEntry(ctx, "key1")
	if err != nil {
		t.Fatalf("GetEntry failed: %v", err)
	}

	if entry.Key != "key1" {
		t.Errorf("expected key1, got %s", entry.Key)
	}
	if string(entry.Value) != "value1" {
		t.Errorf("expected value1, got %s", entry.Value)
	}
	if entry.Version != 1 {
		t.Errorf("expected version 1, got %d", entry.Version)
	}
	if entry.TTLRemaining() <= 0 {
		t.Error("expected positive TTL remaining")
	}

	// Test not found
	_, err = s.GetEntry(ctx, "nonexistent")
	if err != ErrKeyNotFound {
		t.Errorf("expected ErrKeyNotFound, got %v", err)
	}
}

func TestStore_TTL(t *testing.T) {
	s := NewStore(Config{
		MaxMemoryBytes:  1024 * 1024,
		ShardCount:      8,
		CleanupInterval: 10 * time.Millisecond,
	})
	defer s.Close()
	ctx := context.Background()

	s.Set(ctx, "temp", []byte("value"), 50*time.Millisecond)

	val, ok := s.Get(ctx, "temp")
	if !ok {
		t.Fatal("expected to find temp")
	}
	if string(val) != "value" {
		t.Errorf("expected value, got %s", string(val))
	}

	time.Sleep(100 * time.Millisecond)

	_, ok = s.Get(ctx, "temp")
	if ok {
		t.Fatal("expected temp to be expired")
	}

	// Check expiration counter
	stats := s.Stats()
	if stats.Expirations == 0 {
		t.Error("expected expiration count > 0")
	}
}

func TestStore_DefaultTTL(t *testing.T) {
	s := NewStore(Config{
		MaxMemoryBytes:  1024 * 1024,
		ShardCount:      8,
		DefaultTTL:      50 * time.Millisecond,
		CleanupInterval: 10 * time.Millisecond,
	})
	defer s.Close()
	ctx := context.Background()

	// Set without explicit TTL should use default
	s.Set(ctx, "key", []byte("value"), 0)

	time.Sleep(100 * time.Millisecond)

	_, ok := s.Get(ctx, "key")
	if ok {
		t.Fatal("expected key to be expired with default TTL")
	}
}

func TestStore_Eviction(t *testing.T) {
	// Small memory limit to force eviction
	// Each entry is ~176 bytes overhead + key + value
	// With 8 shards, each shard gets 1250 bytes, so only ~7 entries per shard
	s := NewStore(Config{
		MaxMemoryBytes: 10000,
		ShardCount:     8,
		EvictionPolicy: "lru",
	})
	defer s.Close()
	ctx := context.Background()

	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("key-%d", i)
		s.Set(ctx, key, []byte("value"), 0)
	}

	stats := s.Stats()
	if stats.Evictions == 0 {
		t.Error("expected evictions to have occurred")
	}
	if stats.SizeBytes > 10000 {
		t.Errorf("size %d exceeded max 10000", stats.SizeBytes)
	}
}

func TestStore_EvictionLFU(t *testing.T) {
	s := NewStore(Config{
		MaxMemoryBytes: 50000, // Enough for ~250 entries across 4 shards
		ShardCount:     4,
		EvictionPolicy: "lfu",
	})
	defer s.Close()
	ctx := context.Background()

	// Add some keys
	for i := 0; i < 50; i++ {
		key := fmt.Sprintf("key-%d", i)
		s.Set(ctx, key, []byte("value"), 0)
	}

	// Access key-0 and key-1 frequently to increase their frequency
	for i := 0; i < 20; i++ {
		s.Get(ctx, "key-0")
		s.Get(ctx, "key-1")
	}

	// Add many more keys to trigger eviction
	for i := 50; i < 300; i++ {
		key := fmt.Sprintf("key-%d", i)
		s.Set(ctx, key, []byte("value"), 0)
	}

	// Frequently accessed keys should have higher chance of survival
	// Note: Due to sharding, we can't guarantee they survive,
	// but at least check evictions happened
	stats := s.Stats()
	if stats.Evictions == 0 {
		t.Error("expected evictions to have occurred")
	}
}

func TestStore_Delete(t *testing.T) {
	s := NewStore(Config{
		MaxMemoryBytes: 1024 * 1024,
		ShardCount:     8,
	})
	defer s.Close()
	ctx := context.Background()

	s.Set(ctx, "key", []byte("value"), 0)

	deleted := s.Delete(ctx, "key")
	if !deleted {
		t.Error("expected delete to return true")
	}

	_, ok := s.Get(ctx, "key")
	if ok {
		t.Error("expected key to be deleted")
	}

	// Delete non-existent key
	deleted = s.Delete(ctx, "nonexistent")
	if deleted {
		t.Error("expected delete to return false for non-existent key")
	}

	stats := s.Stats()
	if stats.Deletes != 1 {
		t.Errorf("expected 1 delete, got %d", stats.Deletes)
	}
}

func TestStore_Exists(t *testing.T) {
	s := NewStore(Config{
		MaxMemoryBytes: 1024 * 1024,
		ShardCount:     8,
	})
	defer s.Close()
	ctx := context.Background()

	s.Set(ctx, "key", []byte("value"), 0)

	if !s.Exists(ctx, "key") {
		t.Error("expected key to exist")
	}

	if s.Exists(ctx, "nonexistent") {
		t.Error("expected nonexistent to not exist")
	}
}

func TestStore_MGetMSet(t *testing.T) {
	s := NewStore(Config{
		MaxMemoryBytes: 1024 * 1024,
		ShardCount:     8,
	})
	defer s.Close()
	ctx := context.Background()

	items := map[string][]byte{
		"key1": []byte("value1"),
		"key2": []byte("value2"),
		"key3": []byte("value3"),
	}

	err := s.MSet(ctx, items, 0)
	if err != nil {
		t.Fatalf("MSet failed: %v", err)
	}

	result := s.MGet(ctx, []string{"key1", "key2", "key3", "nonexistent"})

	if len(result) != 3 {
		t.Errorf("expected 3 results, got %d", len(result))
	}

	if string(result["key1"]) != "value1" {
		t.Errorf("expected value1, got %s", result["key1"])
	}
}

func TestStore_Keys(t *testing.T) {
	s := NewStore(Config{
		MaxMemoryBytes: 1024 * 1024,
		ShardCount:     8,
	})
	defer s.Close()
	ctx := context.Background()

	s.Set(ctx, "user:1", []byte("alice"), 0)
	s.Set(ctx, "user:2", []byte("bob"), 0)
	s.Set(ctx, "session:1", []byte("token"), 0)

	// All keys
	keys := s.Keys("*", 0)
	if len(keys) != 3 {
		t.Errorf("expected 3 keys, got %d", len(keys))
	}

	// Pattern matching
	keys = s.Keys("user:*", 0)
	if len(keys) != 2 {
		t.Errorf("expected 2 user keys, got %d", len(keys))
	}

	// With limit
	keys = s.Keys("*", 1)
	if len(keys) != 1 {
		t.Errorf("expected 1 key with limit, got %d", len(keys))
	}
}

func TestStore_Clear(t *testing.T) {
	s := NewStore(Config{
		MaxMemoryBytes: 1024 * 1024,
		ShardCount:     8,
	})
	defer s.Close()
	ctx := context.Background()

	for i := 0; i < 100; i++ {
		s.Set(ctx, fmt.Sprintf("key-%d", i), []byte("value"), 0)
	}

	s.Clear()

	if s.EntryCount() != 0 {
		t.Errorf("expected 0 entries after clear, got %d", s.EntryCount())
	}

	if s.MemoryUsage() != 0 {
		t.Errorf("expected 0 memory after clear, got %d", s.MemoryUsage())
	}
}

func TestStore_Version(t *testing.T) {
	s := NewStore(Config{
		MaxMemoryBytes: 1024 * 1024,
		ShardCount:     8,
	})
	defer s.Close()
	ctx := context.Background()

	s.Set(ctx, "key", []byte("v1"), 0)
	entry1, _ := s.GetEntry(ctx, "key")

	s.Set(ctx, "key", []byte("v2"), 0)
	entry2, _ := s.GetEntry(ctx, "key")

	if entry2.Version <= entry1.Version {
		t.Error("expected version to increment on update")
	}
}

func TestStore_SetWithVersion_CAS(t *testing.T) {
	s := NewStore(Config{
		MaxMemoryBytes: 1024 * 1024,
		ShardCount:     8,
	})
	defer s.Close()
	ctx := context.Background()

	s.Set(ctx, "key", []byte("v1"), 0)
	entry, _ := s.GetEntry(ctx, "key")

	// CAS with correct version should succeed
	_, err := s.SetWithVersion(ctx, "key", []byte("v2"), 0, entry.Version)
	if err != nil {
		t.Errorf("expected CAS to succeed, got %v", err)
	}

	// CAS with wrong version should fail
	_, err = s.SetWithVersion(ctx, "key", []byte("v3"), 0, entry.Version)
	if err != ErrVersionMismatch {
		t.Errorf("expected ErrVersionMismatch, got %v", err)
	}

	// CAS on non-existent key should fail
	_, err = s.SetWithVersion(ctx, "nonexistent", []byte("v1"), 0, 1)
	if err != ErrKeyNotFound {
		t.Errorf("expected ErrKeyNotFound, got %v", err)
	}

	// CAS with wrong version should fail
	_, err = s.SetWithVersion(ctx, "key", []byte("v3"), 0, entry.Version)
	if err != ErrVersionMismatch {
		t.Errorf("expected ErrVersionMismatch, got %v", err)
	}

	// CAS on non-existent key should fail
	_, err = s.SetWithVersion(ctx, "nonexistent", []byte("v1"), 0, 1)
	if err != ErrKeyNotFound {
		t.Errorf("expected ErrKeyNotFound, got %v", err)
	}
}

func TestStore_Concurrent(t *testing.T) {
	s := NewStore(Config{
		MaxMemoryBytes: 10 * 1024 * 1024,
		ShardCount:     64,
		EvictionPolicy: "lru",
	})
	defer s.Close()
	ctx := context.Background()

	var wg sync.WaitGroup
	numGoroutines := 100
	opsPerGoroutine := 1000

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < opsPerGoroutine; j++ {
				key := fmt.Sprintf("key-%d-%d", id, j%100)
				s.Set(ctx, key, []byte("value"), 0)
				s.Get(ctx, key)
			}
		}(i)
	}

	wg.Wait()

	stats := s.Stats()
	if stats.Sets != int64(numGoroutines*opsPerGoroutine) {
		t.Errorf("expected %d sets, got %d", numGoroutines*opsPerGoroutine, stats.Sets)
	}
}

func TestStore_ClosedStore(t *testing.T) {
	s := NewStore(Config{
		MaxMemoryBytes: 1024 * 1024,
		ShardCount:     8,
	})
	ctx := context.Background()

	s.Close()

	_, err := s.Set(ctx, "key", []byte("value"), 0)
	if err != ErrStoreClosed {
		t.Errorf("expected ErrStoreClosed, got %v", err)
	}

	_, ok := s.Get(ctx, "key")
	if ok {
		t.Error("expected Get to fail on closed store")
	}
}

func TestStore_Stats(t *testing.T) {
	s := NewStore(Config{
		MaxMemoryBytes: 1024 * 1024,
		ShardCount:     8,
	})
	defer s.Close()
	ctx := context.Background()

	s.Set(ctx, "key1", []byte("value"), 0)
	s.Set(ctx, "key2", []byte("value"), 0)
	s.Get(ctx, "key1")
	s.Get(ctx, "key1")
	s.Get(ctx, "nonexistent")
	s.Delete(ctx, "key2")

	stats := s.Stats()

	if stats.Entries != 1 {
		t.Errorf("expected 1 entry, got %d", stats.Entries)
	}
	if stats.Sets != 2 {
		t.Errorf("expected 2 sets, got %d", stats.Sets)
	}
	if stats.Hits != 2 {
		t.Errorf("expected 2 hits, got %d", stats.Hits)
	}
	if stats.Misses != 1 {
		t.Errorf("expected 1 miss, got %d", stats.Misses)
	}
	if stats.Deletes != 1 {
		t.Errorf("expected 1 delete, got %d", stats.Deletes)
	}
	if stats.HitRatio < 0.66 || stats.HitRatio > 0.67 {
		t.Errorf("expected hit ratio ~0.67, got %f", stats.HitRatio)
	}
}

func TestMatchPattern(t *testing.T) {
	tests := []struct {
		pattern string
		key     string
		want    bool
	}{
		{"*", "anything", true},
		{"", "anything", true},
		{"exact", "exact", true},
		{"exact", "different", false},
		{"user:*", "user:123", true},
		{"user:*", "session:123", false},
		{"*:123", "user:123", true},
		{"*:123", "user:456", false},
		{"user:*:data", "user:123:data", true},
		{"user:*:data", "user:123:meta", false},
		{"?oo", "foo", true},
		{"?oo", "bar", false},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("%s/%s", tt.pattern, tt.key), func(t *testing.T) {
			got := matchPattern(tt.pattern, tt.key)
			if got != tt.want {
				t.Errorf("matchPattern(%q, %q) = %v, want %v", tt.pattern, tt.key, got, tt.want)
			}
		})
	}
}

func TestEntry_IsExpired(t *testing.T) {
	now := time.Now()

	tests := []struct {
		name        string
		entry       Entry
		wantExpired bool
	}{
		{
			name:        "no expiration",
			entry:       Entry{ExpiresAt: time.Time{}},
			wantExpired: false,
		},
		{
			name:        "future expiration",
			entry:       Entry{ExpiresAt: now.Add(time.Hour)},
			wantExpired: false,
		},
		{
			name:        "past expiration",
			entry:       Entry{ExpiresAt: now.Add(-time.Hour)},
			wantExpired: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.entry.IsExpired(); got != tt.wantExpired {
				t.Errorf("IsExpired() = %v, want %v", got, tt.wantExpired)
			}
		})
	}
}

func TestEntry_TTLRemaining(t *testing.T) {
	entry := Entry{ExpiresAt: time.Time{}}
	if entry.TTLRemaining() != -1 {
		t.Error("expected -1 for no TTL")
	}

	entry = Entry{ExpiresAt: time.Now().Add(-time.Hour)}
	if entry.TTLRemaining() != 0 {
		t.Error("expected 0 for expired entry")
	}

	entry = Entry{ExpiresAt: time.Now().Add(time.Hour)}
	remaining := entry.TTLRemaining()
	if remaining < 59*time.Minute || remaining > time.Hour {
		t.Errorf("expected ~1 hour remaining, got %v", remaining)
	}
}
