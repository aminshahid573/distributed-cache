package hash

import (
	"fmt"
	"testing"
)

func BenchmarkRing_GetNode(b *testing.B) {
	ring := NewRing(150)

	for i := 1; i <= 10; i++ {
		ring.AddNode(Node{
			ID:   fmt.Sprintf("node-%d", i),
			Addr: fmt.Sprintf("localhost:800%d", i),
		})
	}

	keys := make([]string, 1000)
	for i := range keys {
		keys[i] = fmt.Sprintf("benchmark-key-%d", i)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ring.GetNode(keys[i%1000])
	}
}

func BenchmarkRing_GetNodes(b *testing.B) {
	ring := NewRing(150)

	for i := 1; i <= 10; i++ {
		ring.AddNode(Node{
			ID:   fmt.Sprintf("node-%d", i),
			Addr: fmt.Sprintf("localhost:800%d", i),
		})
	}

	keys := make([]string, 1000)
	for i := range keys {
		keys[i] = fmt.Sprintf("benchmark-key-%d", i)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ring.GetNodes(keys[i%1000], 3)
	}
}

func BenchmarkRing_AddNode(b *testing.B) {
	for i := 0; i < b.N; i++ {
		ring := NewRing(150)
		ring.AddNode(Node{
			ID:   "node-1",
			Addr: "localhost:8001",
		})
	}
}

func BenchmarkRing_RemoveNode(b *testing.B) {
	b.StopTimer()
	rings := make([]*Ring, b.N)
	for i := 0; i < b.N; i++ {
		rings[i] = NewRing(150)
		rings[i].AddNode(Node{ID: "node-1", Addr: "localhost:8001"})
		rings[i].AddNode(Node{ID: "node-2", Addr: "localhost:8002"})
	}
	b.StartTimer()

	for i := 0; i < b.N; i++ {
		rings[i].RemoveNode("node-1")
	}
}

func BenchmarkRing_GetNode_Parallel(b *testing.B) {
	ring := NewRing(150)

	for i := 1; i <= 10; i++ {
		ring.AddNode(Node{
			ID:   fmt.Sprintf("node-%d", i),
			Addr: fmt.Sprintf("localhost:800%d", i),
		})
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := fmt.Sprintf("benchmark-key-%d", i)
			ring.GetNode(key)
			i++
		}
	})
}

func BenchmarkRing_VNodes50(b *testing.B) {
	benchmarkRingWithVNodes(b, 50)
}

func BenchmarkRing_VNodes100(b *testing.B) {
	benchmarkRingWithVNodes(b, 100)
}

func BenchmarkRing_VNodes150(b *testing.B) {
	benchmarkRingWithVNodes(b, 150)
}

func BenchmarkRing_VNodes300(b *testing.B) {
	benchmarkRingWithVNodes(b, 300)
}

func benchmarkRingWithVNodes(b *testing.B, vnodes int) {
	ring := NewRing(vnodes)

	for i := 1; i <= 10; i++ {
		ring.AddNode(Node{
			ID:   fmt.Sprintf("node-%d", i),
			Addr: fmt.Sprintf("localhost:800%d", i),
		})
	}

	keys := make([]string, 1000)
	for i := range keys {
		keys[i] = fmt.Sprintf("benchmark-key-%d", i)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ring.GetNode(keys[i%1000])
	}
}

func BenchmarkRing_KeyDistribution(b *testing.B) {
	ring := NewRing(150)

	for i := 1; i <= 5; i++ {
		ring.AddNode(Node{
			ID:   fmt.Sprintf("node-%d", i),
			Addr: fmt.Sprintf("localhost:800%d", i),
		})
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ring.KeyDistribution(1000)
	}
}
