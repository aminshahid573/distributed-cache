package cache

import (
	"context"
	"fmt"
	"math/rand"
	"testing"
)

func BenchmarkStore_Get(b *testing.B) {
	s := NewStore(Config{
		MaxMemoryBytes: 100 * 1024 * 1024,
		ShardCount:     256,
		EvictionPolicy: "lru",
	})
	defer s.Close()
	ctx := context.Background()

	// Pre-populate
	for i := 0; i < 10000; i++ {
		key := fmt.Sprintf("key-%d", i)
		s.Set(ctx, key, []byte("value"), 0)
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := fmt.Sprintf("key-%d", i%10000)
			s.Get(ctx, key)
			i++
		}
	})
}

func BenchmarkStore_Set(b *testing.B) {
	s := NewStore(Config{
		MaxMemoryBytes: 100 * 1024 * 1024,
		ShardCount:     256,
		EvictionPolicy: "lru",
	})
	defer s.Close()
	ctx := context.Background()

	value := []byte("benchmark-value-data")

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := fmt.Sprintf("key-%d", i)
			s.Set(ctx, key, value, 0)
			i++
		}
	})
}

func BenchmarkStore_GetSet_Mixed(b *testing.B) {
	s := NewStore(Config{
		MaxMemoryBytes: 100 * 1024 * 1024,
		ShardCount:     256,
		EvictionPolicy: "lru",
	})
	defer s.Close()
	ctx := context.Background()

	// Pre-populate
	for i := 0; i < 10000; i++ {
		key := fmt.Sprintf("key-%d", i)
		s.Set(ctx, key, []byte("value"), 0)
	}

	value := []byte("benchmark-value-data")

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		r := rand.New(rand.NewSource(42))
		i := 0
		for pb.Next() {
			key := fmt.Sprintf("key-%d", i%10000)
			if r.Float32() < 0.8 { // 80% reads
				s.Get(ctx, key)
			} else {
				s.Set(ctx, key, value, 0)
			}
			i++
		}
	})
}

func BenchmarkStore_Set_1KB(b *testing.B) {
	s := NewStore(Config{
		MaxMemoryBytes: 500 * 1024 * 1024,
		ShardCount:     256,
		EvictionPolicy: "lru",
	})
	defer s.Close()
	ctx := context.Background()

	value := make([]byte, 1024)
	for i := range value {
		value[i] = byte(i % 256)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := fmt.Sprintf("key-%d", i)
		s.Set(ctx, key, value, 0)
	}
}

func BenchmarkStore_Get_1KB(b *testing.B) {
	s := NewStore(Config{
		MaxMemoryBytes: 500 * 1024 * 1024,
		ShardCount:     256,
		EvictionPolicy: "lru",
	})
	defer s.Close()
	ctx := context.Background()

	value := make([]byte, 1024)
	for i := 0; i < 10000; i++ {
		key := fmt.Sprintf("key-%d", i)
		s.Set(ctx, key, value, 0)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := fmt.Sprintf("key-%d", i%10000)
		s.Get(ctx, key)
	}
}

func BenchmarkStore_LRU_Eviction(b *testing.B) {
	s := NewStore(Config{
		MaxMemoryBytes: 1024 * 1024, // 1MB - will force eviction
		ShardCount:     64,
		EvictionPolicy: "lru",
	})
	defer s.Close()
	ctx := context.Background()

	value := make([]byte, 512)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := fmt.Sprintf("key-%d", i)
		s.Set(ctx, key, value, 0)
	}
}

func BenchmarkStore_LFU_Eviction(b *testing.B) {
	s := NewStore(Config{
		MaxMemoryBytes: 1024 * 1024, // 1MB - will force eviction
		ShardCount:     64,
		EvictionPolicy: "lfu",
	})
	defer s.Close()
	ctx := context.Background()

	value := make([]byte, 512)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := fmt.Sprintf("key-%d", i)
		s.Set(ctx, key, value, 0)
	}
}

func BenchmarkFNVHash(b *testing.B) {
	keys := make([]string, 1000)
	for i := range keys {
		keys[i] = fmt.Sprintf("benchmark-key-%d", i)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fnvHash(keys[i%1000])
	}
}

func BenchmarkMatchPattern(b *testing.B) {
	patterns := []struct {
		pattern string
		key     string
	}{
		{"*", "anything"},
		{"user:*", "user:12345"},
		{"user:*:session:*", "user:12345:session:abc"},
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p := patterns[i%len(patterns)]
		matchPattern(p.pattern, p.key)
	}
}
