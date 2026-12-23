package queue

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/faustbrian/go-queue/v2/core"
	"github.com/faustbrian/go-queue/v2/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Each handler execution sees the backend delivery count and its own 1-based
// execution number within the delivery, through the worker and Task paths.
func TestHandlerContextCarriesTheAttempt(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var seen []job.Attempt
	record := func(ctx context.Context) error {
		attempt, ok := job.AttemptFromContext(ctx)
		require.True(t, ok)
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, attempt)
		if len(seen) < 3 {
			return errors.New("transient")
		}
		return nil
	}
	q, err := NewQueue(WithWorker(NewRing(WithFn(func(ctx context.Context, _ core.TaskMessage) error {
		return record(ctx)
	}))))
	require.NoError(t, err)

	message := &job.Message{Timeout: time.Second, RetryCount: 2, RetryDelay: time.Nanosecond}
	message.SetDeliveryAttempt(4)
	require.NoError(t, q.handle(message))
	assert.Equal(t, []job.Attempt{{Delivery: 4, Handler: 1}, {Delivery: 4, Handler: 2}, {Delivery: 4, Handler: 3}}, seen)

	seen = nil
	task := &job.Message{Timeout: time.Second, RetryCount: 2, RetryDelay: time.Nanosecond, Task: record}
	require.NoError(t, q.handle(task))
	assert.Equal(t, []job.Attempt{{Handler: 1}, {Handler: 2}, {Handler: 3}}, seen)
}
