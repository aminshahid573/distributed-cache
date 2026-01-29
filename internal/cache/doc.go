// Package cache implements the core in-memory storage engine.
// It provides a concurrent, sharded map structure with support for TTL-based expiration,
// eviction policies (LRU/LFU), and thread-safe access.
package cache
