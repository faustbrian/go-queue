package queue

import (
	"testing"
	"time"
)

// TestCallerLockDoesNotBlockQueueOrRing guards the deprecated embedded
// Mutex: a caller holding it must not block the queue's own scheduling or the
// ring buffer, which use an unexported mutex.
func TestCallerLockDoesNotBlockQueueOrRing(t *testing.T) {
	t.Parallel()

	ring := NewRing()
	stopping := NewRing()
	q, err := NewQueue(WithWorker(NewRing()))
	if err != nil {
		t.Fatal(err)
	}
	ring.Lock()
	defer ring.Unlock()
	stopping.Lock()
	defer stopping.Unlock()
	q.Lock()
	defer q.Unlock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = ring.Queue(mockMessage{message: "held"})
		_, _ = ring.Request()
		_ = stopping.stopIntake()
		q.UpdateWorkerCount(2)
		_ = q.hasWorkerCapacity()
		q.UpdateWorkerCount(0)
		q.Start()
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("a caller holding the embedded Mutex blocked the ring or the queue")
	}
}
