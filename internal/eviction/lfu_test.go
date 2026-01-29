package eviction

import (
	"testing"
)

func TestLFU_Basic(t *testing.T) {
	lfu := NewLFU()

	// Add items
	lfu.OnAdd("a", 100)
	lfu.OnAdd("b", 100)
	lfu.OnAdd("c", 100)

	if lfu.Len() != 3 {
		t.Errorf("expected len 3, got %d", lfu.Len())
	}

	// All have frequency 1, should evict oldest (c is most recent, a is oldest in freq bucket)
	key, ok := lfu.Evict()
	if !ok {
		t.Error("expected evict to succeed")
	}
	// LFU evicts from back of list in min-freq bucket (oldest added in that freq)
	if key != "a" {
		t.Errorf("expected to evict 'a' (oldest in freq 1), got '%s'", key)
	}
}

func TestLFU_FrequencyBased(t *testing.T) {
	lfu := NewLFU()

	lfu.OnAdd("a", 100)
	lfu.OnAdd("b", 100)
	lfu.OnAdd("c", 100)

	// Access 'a' and 'b' to increase their frequency
	lfu.OnAccess("a")
	lfu.OnAccess("a")
	lfu.OnAccess("b")

	// 'c' has frequency 1, 'b' has 2, 'a' has 3
	// Should evict 'c' first (lowest frequency)
	key, _ := lfu.Evict()
	if key != "c" {
		t.Errorf("expected to evict 'c' (freq 1), got '%s'", key)
	}

	// Now 'b' has lowest frequency (2)
	key, _ = lfu.Evict()
	if key != "b" {
		t.Errorf("expected to evict 'b' (freq 2), got '%s'", key)
	}

	// Finally 'a'
	key, _ = lfu.Evict()
	if key != "a" {
		t.Errorf("expected to evict 'a', got '%s'", key)
	}
}

func TestLFU_Delete(t *testing.T) {
	lfu := NewLFU()

	lfu.OnAdd("a", 100)
	lfu.OnAdd("b", 100)
	lfu.OnAdd("c", 100)

	lfu.OnAccess("b") // b now has freq 2

	lfu.OnDelete("a")

	if lfu.Len() != 2 {
		t.Errorf("expected len 2, got %d", lfu.Len())
	}

	// 'c' has freq 1 (min), should be evicted
	key, _ := lfu.Evict()
	if key != "c" {
		t.Errorf("expected 'c', got '%s'", key)
	}
}

func TestLFU_EvictEmpty(t *testing.T) {
	lfu := NewLFU()

	_, ok := lfu.Evict()
	if ok {
		t.Error("expected evict to return false on empty LFU")
	}
}

func TestLFU_AddExisting(t *testing.T) {
	lfu := NewLFU()

	lfu.OnAdd("a", 100)
	lfu.OnAdd("a", 200) // Re-add should act as access

	if lfu.Len() != 1 {
		t.Errorf("expected len 1, got %d", lfu.Len())
	}

	// Add another item
	lfu.OnAdd("b", 100)

	// 'a' has freq 2, 'b' has freq 1
	// Should evict 'b'
	key, _ := lfu.Evict()
	if key != "b" {
		t.Errorf("expected 'b' (lower freq), got '%s'", key)
	}
}

func TestLFU_AccessNonExistent(t *testing.T) {
	lfu := NewLFU()

	// Should not panic
	lfu.OnAccess("nonexistent")

	if lfu.Len() != 0 {
		t.Error("accessing non-existent key should not add it")
	}
}

func TestLFU_DeleteNonExistent(t *testing.T) {
	lfu := NewLFU()

	// Should not panic
	lfu.OnDelete("nonexistent")

	if lfu.Len() != 0 {
		t.Error("deleting non-existent key should not affect length")
	}
}

func TestLFU_MinFreqUpdate(t *testing.T) {
	lfu := NewLFU()

	lfu.OnAdd("a", 100)
	lfu.OnAccess("a") // freq 2

	lfu.OnAdd("b", 100) // freq 1, minFreq should be 1

	// Should evict 'b' (freq 1)
	key, _ := lfu.Evict()
	if key != "b" {
		t.Errorf("expected 'b', got '%s'", key)
	}

	// Now only 'a' left with freq 2
	// minFreq should update to 2
	key, ok := lfu.Evict()
	if !ok || key != "a" {
		t.Errorf("expected 'a', got '%s', ok=%v", key, ok)
	}
}

func TestLFU_SameFrequencyEvictsOldest(t *testing.T) {
	lfu := NewLFU()

	// Add in order
	lfu.OnAdd("first", 100)
	lfu.OnAdd("second", 100)
	lfu.OnAdd("third", 100)

	// All have same frequency, should evict in order of addition
	// LFU uses PushFront, so Back() is oldest
	key1, _ := lfu.Evict()
	key2, _ := lfu.Evict()
	key3, _ := lfu.Evict()

	if key1 != "first" {
		t.Errorf("expected 'first', got '%s'", key1)
	}
	if key2 != "second" {
		t.Errorf("expected 'second', got '%s'", key2)
	}
	if key3 != "third" {
		t.Errorf("expected 'third', got '%s'", key3)
	}
}
