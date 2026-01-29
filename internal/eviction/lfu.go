package eviction

import "container/list"

type lfuEntry struct {
	key   string
	count uint64
}

// LFU implements the Least Frequently Used eviction policy.
type LFU struct {
	items   map[string]*list.Element
	freqs   map[uint64]*list.List
	minFreq uint64
}

// NewLFU creates a new LFU evictor.
func NewLFU() *LFU {
	return &LFU{
		items: make(map[string]*list.Element),
		freqs: make(map[uint64]*list.List),
	}
}

// OnAccess increments the frequency of the key.
func (l *LFU) OnAccess(key string) {
	ele, ok := l.items[key]
	if !ok {
		return
	}

	entry := ele.Value.(*lfuEntry)
	oldFreq := entry.count
	l.freqs[oldFreq].Remove(ele)
	if l.freqs[oldFreq].Len() == 0 {
		delete(l.freqs, oldFreq)
		if l.minFreq == oldFreq {
			l.minFreq = oldFreq + 1
		}
	}

	entry.count++
	l.items[key] = l.addToFreqList(entry.count, entry)
}

// OnAdd adds a new key with frequency 1.
func (l *LFU) OnAdd(key string, size int64) {
	if _, ok := l.items[key]; ok {
		l.OnAccess(key)
		return
	}

	entry := &lfuEntry{key: key, count: 1}
	l.items[key] = l.addToFreqList(1, entry)
	l.minFreq = 1
}

// OnDelete removes the key.
func (l *LFU) OnDelete(key string) {
	ele, ok := l.items[key]
	if !ok {
		return
	}
	entry := ele.Value.(*lfuEntry)
	freq := entry.count
	l.freqs[freq].Remove(ele)
	if l.freqs[freq].Len() == 0 {
		delete(l.freqs, freq)
		// Update minFreq if we deleted from min frequency bucket
		if l.minFreq == freq && len(l.items) > 1 {
			// Find new minimum
			l.updateMinFreq()
		}
	}
	delete(l.items, key)
}

// Evict removes and returns the least frequently used item.
func (l *LFU) Evict() (string, bool) {
	if len(l.items) == 0 {
		return "", false
	}

	// Find the minimum frequency list
	lst, ok := l.freqs[l.minFreq]
	if !ok || lst.Len() == 0 {
		// minFreq is stale, find the actual minimum
		l.updateMinFreq()
		lst, ok = l.freqs[l.minFreq]
		if !ok || lst.Len() == 0 {
			return "", false
		}
	}

	ele := lst.Back()
	if ele == nil {
		return "", false
	}

	entry := ele.Value.(*lfuEntry)
	key := entry.key

	// Remove the element
	lst.Remove(ele)
	if lst.Len() == 0 {
		delete(l.freqs, l.minFreq)
	}
	delete(l.items, key)

	// Update minFreq for next eviction
	if len(l.items) > 0 {
		l.updateMinFreq()
	}

	return key, true
}

// Len returns the number of items tracked.
func (l *LFU) Len() int {
	return len(l.items)
}

// Clear removes all items.
func (l *LFU) Clear() {
	l.items = make(map[string]*list.Element)
	l.freqs = make(map[uint64]*list.List)
	l.minFreq = 0
}

func (l *LFU) addToFreqList(freq uint64, entry *lfuEntry) *list.Element {
	if _, ok := l.freqs[freq]; !ok {
		l.freqs[freq] = list.New()
	}
	return l.freqs[freq].PushFront(entry)
}

func (l *LFU) updateMinFreq() {
	l.minFreq = 0
	for freq := range l.freqs {
		if l.minFreq == 0 || freq < l.minFreq {
			l.minFreq = freq
		}
	}
}
