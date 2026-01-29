package eviction

import (
	"testing"
)

func TestLRU_Basic(t *testing.T) {
	lru := NewLRU()

	// Add items
	lru.OnAdd("a", 100)
	lru.OnAdd("b", 100)
	lru.OnAdd("c", 100)

	if lru.Len() != 3 {
		t.Errorf("expected len 3, got %d", lru.Len())
	}

	// Evict should return oldest (a)
	key, ok := lru.Evict()
	if !ok || key != "a" {
		t.Errorf("expected to evict 'a', got '%s'", key)
	}

	if lru.Len() != 2 {
		t.Errorf("expected len 2 after evict, got %d", lru.Len())
	}
}

func TestLRU_AccessMovesToFront(t *testing.T) {
	lru := NewLRU()

	lru.OnAdd("a", 100)
	lru.OnAdd("b", 100)
	lru.OnAdd("c", 100)

	// Access 'a' to move it to front
	lru.OnAccess("a")

	// Now evict should return 'b' (oldest non-accessed)
	key, ok := lru.Evict()
	if !ok || key != "b" {
		t.Errorf("expected to evict 'b', got '%s'", key)
	}

	// Next evict should return 'c'
	key, ok = lru.Evict()
	if !ok || key != "c" {
		t.Errorf("expected to evict 'c', got '%s'", key)
	}

	// Finally 'a'
	key, ok = lru.Evict()
	if !ok || key != "a" {
		t.Errorf("expected to evict 'a', got '%s'", key)
	}
}

func TestLRU_Delete(t *testing.T) {
	lru := NewLRU()

	lru.OnAdd("a", 100)
	lru.OnAdd("b", 100)
	lru.OnAdd("c", 100)

	lru.OnDelete("b")

	if lru.Len() != 2 {
		t.Errorf("expected len 2 after delete, got %d", lru.Len())
	}

	// Evict should skip 'b'
	key, _ := lru.Evict()
	if key != "a" {
		t.Errorf("expected 'a', got '%s'", key)
	}

	key, _ = lru.Evict()
	if key != "c" {
		t.Errorf("expected 'c', got '%s'", key)
	}
}

func TestLRU_EvictEmpty(t *testing.T) {
	lru := NewLRU()

	_, ok := lru.Evict()
	if ok {
		t.Error("expected evict to return false on empty LRU")
	}
}

func TestLRU_AddExisting(t *testing.T) {
	lru := NewLRU()

	lru.OnAdd("a", 100)
	lru.OnAdd("b", 100)
	lru.OnAdd("a", 200) // Re-add 'a'

	if lru.Len() != 2 {
		t.Errorf("expected len 2, got %d", lru.Len())
	}

	// 'a' should be at front now, so 'b' should be evicted first
	key, _ := lru.Evict()
	if key != "b" {
		t.Errorf("expected 'b', got '%s'", key)
	}
}

func TestLRU_AccessNonExistent(t *testing.T) {
	lru := NewLRU()

	// Should not panic
	lru.OnAccess("nonexistent")

	if lru.Len() != 0 {
		t.Error("accessing non-existent key should not add it")
	}
}

func TestLRU_DeleteNonExistent(t *testing.T) {
	lru := NewLRU()

	// Should not panic
	lru.OnDelete("nonexistent")

	if lru.Len() != 0 {
		t.Error("deleting non-existent key should not affect length")
	}
}
