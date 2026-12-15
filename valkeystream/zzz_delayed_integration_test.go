//go:build integration

package valkeystream

import (
	"context"
	"testing"
	"time"

	queue "github.com/faustbrian/go-queue/v2"
	"github.com/faustbrian/go-queue/v2/internal/streamqueue"
	"github.com/faustbrian/go-queue/v2/typed"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type delayedReminder struct {
	Account string `json:"account"`
}

var sendDelayedReminder = typed.Define[delayedReminder]("send-delayed-reminder")

type handledReminder struct {
	reminder delayedReminder
	at       time.Time
}

// TestValkey9DelayedTypedJobIsDeliveredAfterItsDueTimeAndNotBefore proves
// delayed dispatch on a real Valkey server: a typed job dispatched with a delay
// waits in the delay store, is not delivered before its due time, and is
// handled after it.
func TestValkey9DelayedTypedJobIsDeliveredAfterItsDueTimeAndNotBefore(t *testing.T) {
	_, endpoint := startValkey9(t, nil, nil)
	const stream = "delayed-typed"
	client := integrationClient(t, endpoint)

	registry := typed.NewRegistry()
	handled := make(chan handledReminder, 1)
	require.NoError(t, typed.Register(registry, sendDelayedReminder,
		func(_ context.Context, reminder delayedReminder) error {
			handled <- handledReminder{reminder: reminder, at: time.Now()}
			return nil
		}))
	options := append(integrationWorkerOptions(endpoint, stream, "worker-1"),
		WithRunFunc(registry.Handle), WithRequestTimeout(100*time.Millisecond))
	worker, err := NewWorkerE(options...)
	require.NoError(t, err)
	q, err := queue.NewQueue(queue.WithWorker(worker), queue.WithWorkerCount(1))
	require.NoError(t, err)
	q.Start()
	t.Cleanup(q.Release)

	publisher, err := NewPublisherE(WithAddress(endpoint), WithStreamName(stream))
	require.NoError(t, err)
	t.Cleanup(func() { _ = publisher.Shutdown() })

	const delay = 3 * time.Second
	dispatchedAt := time.Now()
	require.NoError(t, typed.Dispatch(t.Context(), publisher, sendDelayedReminder,
		delayedReminder{Account: "acct-42"}, typed.WithDelay(delay)))
	due := dispatchedAt.Add(delay)

	delayedKey, err := streamqueue.DelayedKey(stream)
	require.NoError(t, err)
	waiting, err := client.Do(t.Context(),
		client.B().Zcard().Key(delayedKey).Build()).ToInt64()
	require.NoError(t, err)
	assert.Equal(t, int64(1), waiting, "the job must wait in the delay store")

	select {
	case early := <-handled:
		t.Fatalf("job handled %s before its due time", due.Sub(early.at))
	case <-time.After(time.Until(due) - 500*time.Millisecond):
	}
	length, err := client.Do(t.Context(), client.B().Xlen().Key(stream).Build()).ToInt64()
	require.NoError(t, err)
	assert.Zero(t, length, "the job must not reach the stream before its due time")

	select {
	case got := <-handled:
		assert.Equal(t, delayedReminder{Account: "acct-42"}, got.reminder)
		assert.False(t, got.at.Before(due), "job handled before its due time")
		assert.Less(t, got.at.Sub(due), 3*time.Second, "job handled too long after its due time")
	case <-time.After(time.Until(due) + 5*time.Second):
		t.Fatal("delayed job was not handled after its due time")
	}
	waiting, err = client.Do(t.Context(),
		client.B().Zcard().Key(delayedKey).Build()).ToInt64()
	require.NoError(t, err)
	assert.Zero(t, waiting)
}
