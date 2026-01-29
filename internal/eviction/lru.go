package eviction

import "container/list"

// LRU implements the Least Recently Used eviction policy.
type LRU struct {
	ll    *list.List
	items map[string]*list.Element
}

// NewLRU creates a new LRU evictor.
func NewLRU() *LRU {
	return &LRU{
		ll:    list.New(),
		items: make(map[string]*list.Element),
	}
}

// OnAccess moves the accessed key to the front of the list.
func (l *LRU) OnAccess(key string) {
	if ele, ok := l.items[key]; ok {
		l.ll.MoveToFront(ele)
	}
}

// OnAdd adds a new key to the front of the list.
func (l *LRU) OnAdd(key string, size int64) {
	if ele, ok := l.items[key]; ok {
		l.ll.MoveToFront(ele)
		return
	}
	ele := l.ll.PushFront(key)
	l.items[key] = ele
}

// OnDelete removes the key from the list and map.
func (l *LRU) OnDelete(key string) {
	if ele, ok := l.items[key]; ok {
		l.removeElement(ele)
	}
}

// Evict removes and returns the oldest item (at the back of the list).
func (l *LRU) Evict() (string, bool) {
	ele := l.ll.Back()
	if ele == nil {
		return "", false
	}
	key := ele.Value.(string)
	l.removeElement(ele)
	return key, true
}

// Len returns the number of items tracked.
func (l *LRU) Len() int {
	return l.ll.Len()
}

// Clear removes all items.
func (l *LRU) Clear() {
	l.ll = list.New()
	l.items = make(map[string]*list.Element)
}

func (l *LRU) removeElement(e *list.Element) {
	l.ll.Remove(e)
	delete(l.items, e.Value.(string))
}
