package replication

import (
	"context"
	"sync"
	"testing"
	"time"
)

type mockTransport struct {
	mu     sync.Mutex
	events []ReplicationEvent
	fail   bool
}

func (m *mockTransport) Replicate(ctx context.Context, targetID string, event ReplicationEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.fail {
		return context.DeadlineExceeded
	}

	m.events = append(m.events, event)
	return nil
}

func TestReplicator(t *testing.T) {
	transport := &mockTransport{}
	config := DefaultConfig()
	config.RetryDelay = time.Millisecond // fast retry for tests

	rep := NewReplicator(config, transport)
	rep.Start()
	defer rep.Stop()

	// Queue an event
	event := ReplicationEvent{
		Type:      EventSet,
		Key:       "key1",
		Value:     []byte("value1"),
		Target:    "node2",
		Timestamp: time.Now(),
	}

	if err := rep.Queue(event); err != nil {
		t.Fatalf("Queue failed: %v", err)
	}

	// Wait for processing
	time.Sleep(50 * time.Millisecond)

	transport.mu.Lock()
	if len(transport.events) != 1 {
		t.Errorf("expected 1 event, got %d", len(transport.events))
	} else {
		e := transport.events[0]
		if e.Key != "key1" {
			t.Errorf("expected key1, got %s", e.Key)
		}
	}
	transport.mu.Unlock()

	// Check stats
	stats := rep.Stats()
	if stats.QueueSize != 0 {
		t.Errorf("expected queue size 0, got %d", stats.QueueSize)
	}
}

func TestReplicator_Retry(t *testing.T) {
	transport := &mockTransport{fail: true}
	config := DefaultConfig()
	config.RetryAttempts = 2
	config.RetryDelay = time.Millisecond

	rep := NewReplicator(config, transport)
	rep.Start()
	defer rep.Stop()

	event := ReplicationEvent{
		Type:      EventSet,
		Key:       "key1",
		Target:    "node2",
		Timestamp: time.Now(),
	}

	rep.Queue(event)

	time.Sleep(50 * time.Millisecond)

	stats := rep.Stats()
	if stats.Errors != 1 {
		t.Errorf("expected 1 error, got %d", stats.Errors)
	}
}
