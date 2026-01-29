package eviction

// Evictor defines the interface for cache eviction policies.
type Evictor interface {
	// OnAccess is called when an entry is accessed.
	OnAccess(key string)
	// OnAdd is called when a new entry is added.
	OnAdd(key string, size int64)
	// OnDelete is called when an entry is removed.
	OnDelete(key string)
	// Evict selects an entry to evict and removes it from the policy.
	// Returns the key of the evicted entry.
	Evict() (key string, ok bool)
	// Len returns the number of items tracked by the policy.
	Len() int
}
