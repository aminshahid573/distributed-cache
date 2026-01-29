package benchmark

import (
	"context"
	"fmt"
	"testing"

	"github.com/aminshahid573/distributed-cache/internal/cache"
)

func BenchmarkStoreSet(b *testing.B) {
	s := cache.NewStore(cache.DefaultConfig())
	ctx := context.Background()
	value := []byte("value")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := fmt.Sprintf("key-%d", i)
		s.Set(ctx, key, value, 0)
	}
}

func BenchmarkStoreGet(b *testing.B) {
	s := cache.NewStore(cache.DefaultConfig())
	ctx := context.Background()
	value := []byte("value")
	key := "key"
	s.Set(ctx, key, value, 0)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Get(ctx, key)
	}
}

func BenchmarkConcurrentAccess(b *testing.B) {
	s := cache.NewStore(cache.DefaultConfig())
	ctx := context.Background()
	value := []byte("value")

	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := fmt.Sprintf("key-%d", i)
			s.Set(ctx, key, value, 0)
			s.Get(ctx, key)
			i++
		}
	})
}
