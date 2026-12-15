package queue

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/faustbrian/go-queue/v2/core"
	"github.com/faustbrian/go-queue/v2/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type delayedCall struct {
	message *job.Message
	at      time.Time
}

// delayedRing is a Ring that also accepts delayed admission, recording each
// call instead of holding the task.
type delayedRing struct {
	*Ring
	calls []delayedCall
	err   error
}

func (w *delayedRing) QueueAt(ctx context.Context, task core.TaskMessage, at time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if w.err != nil {
		return w.err
	}
	message, ok := task.(*job.Message)
	if !ok {
		return errors.New("delayed task is not a job message")
	}
	w.calls = append(w.calls, delayedCall{message: message, at: at})
	return nil
}

func TestQueueAtAdmitsThroughDelayedWorker(t *testing.T) {
	worker := &delayedRing{Ring: NewRing()}
	q, err := NewQueue(WithWorker(worker))
	require.NoError(t, err)
	at := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)

	err = q.QueueAt(t.Context(), mockMessage{message: "later"}, at,
		job.AllowOption{}.WithRetryCount(2).WithTimeout(time.Minute))

	require.NoError(t, err)
	require.Len(t, worker.calls, 1)
	assert.Equal(t, at, worker.calls[0].at)
	assert.Equal(t, []byte("later"), worker.calls[0].message.Payload())
	assert.Equal(t, int64(2), worker.calls[0].message.RetryCount)
	assert.Equal(t, time.Minute, worker.calls[0].message.Timeout)
	assert.Equal(t, uint64(1), q.SubmittedTasks())
	assert.Zero(t, worker.count, "a delayed task must not reach the immediate ring")
}

func TestQueueAtRejectsWhatItCannotDelay(t *testing.T) {
	at := time.Now().Add(time.Hour)
	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	for name, test := range map[string]struct {
		worker  core.Worker
		ctx     context.Context
		at      time.Time
		message core.QueuedMessage
		opts    []job.AllowOption
		want    error
	}{
		"worker without delay store": {worker: NewRing(), ctx: context.Background(), at: at, want: ErrUnsupported},
		"zero due time":              {ctx: context.Background(), want: ErrInvalidDueTime},
		"nil context":                {at: at, want: context.Canceled},
		"canceled context":           {ctx: canceled, at: at, want: context.Canceled},
		"invalid job options": {
			ctx: context.Background(), at: at, want: job.ErrInvalidMessage,
			opts: []job.AllowOption{job.AllowOption{}.WithRetryCount(-1)},
		},
	} {
		t.Run(name, func(t *testing.T) {
			worker := test.worker
			delayed := &delayedRing{Ring: NewRing()}
			if worker == nil {
				worker = delayed
			}
			q, err := NewQueue(WithWorker(worker))
			require.NoError(t, err)

			err = q.QueueAt(test.ctx, mockMessage{message: "later"}, test.at, test.opts...) //nolint:staticcheck // nil ctx is a tested input.

			require.ErrorIs(t, err, test.want)
			assert.Empty(t, delayed.calls)
			assert.Zero(t, q.SubmittedTasks())
		})
	}
}

func TestQueueAtUnsupportedMatchesStandardSentinel(t *testing.T) {
	q, err := NewQueue(WithWorker(NewRing()))
	require.NoError(t, err)

	err = q.QueueAt(t.Context(), mockMessage{message: "later"}, time.Now())

	assert.ErrorIs(t, err, errors.ErrUnsupported)
}

func TestQueueAtReturnsWorkerFailureWithoutCountingSubmission(t *testing.T) {
	workerErr := errors.New("delay store unavailable")
	worker := &delayedRing{Ring: NewRing(), err: workerErr}
	q, err := NewQueue(WithWorker(worker))
	require.NoError(t, err)

	err = q.QueueAt(t.Context(), mockMessage{message: "later"}, time.Now())

	require.ErrorIs(t, err, workerErr)
	assert.Zero(t, q.SubmittedTasks())
}

func TestQueueAtRejectsAfterShutdown(t *testing.T) {
	worker := &delayedRing{Ring: NewRing()}
	q, err := NewQueue(WithWorker(worker))
	require.NoError(t, err)
	q.Start()
	q.Release()

	err = q.QueueAt(t.Context(), mockMessage{message: "later"}, time.Now())

	require.ErrorIs(t, err, ErrQueueShutdown)
	assert.Empty(t, worker.calls)
}
