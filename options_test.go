package queue

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/faustbrian/go-queue/v2/core"
	"github.com/stretchr/testify/assert"
)

func TestWithRetryInterval(t *testing.T) {
	tests := []struct {
		name     string
		duration time.Duration
		want     time.Duration
	}{
		{
			name:     "Set 2 seconds retry interval",
			duration: 2 * time.Second,
			want:     2 * time.Second,
		},
		{
			name:     "Set 500ms retry interval",
			duration: 500 * time.Millisecond,
			want:     500 * time.Millisecond,
		},
		{
			name:     "Set zero retry interval",
			duration: 0,
			want:     0,
		},
		{
			name:     "Set negative retry interval",
			duration: -1 * time.Second,
			want:     -1 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := NewOptions(WithRetryInterval(tt.duration))
			if opts.retryInterval != tt.want {
				t.Errorf("WithRetryInterval() = %v, want %v", opts.retryInterval, tt.want)
			}
		})
	}
}

func TestNewOptionsUsesBoundedAndNilSafeDefaults(t *testing.T) {
	opts := NewOptions(
		nil,
		OptionFunc(nil),
		WithLogger(nil),
		WithMetric(nil),
		WithObserver(nil),
		WithFn(nil),
	)

	assert.Equal(t, 10_000, opts.queueSize)
	assert.NotNil(t, opts.logger)
	assert.NotNil(t, opts.metric)
	assert.NotNil(t, opts.observer)
	assert.NoError(t, opts.fn(context.Background(), nil))
}

func TestNewOptionsAppliesOptionsAfterNilEntries(t *testing.T) {
	t.Parallel()

	const queueSize = 37
	opts := NewOptions(nil, WithQueueSize(queueSize))
	if opts.queueSize != queueSize {
		t.Fatalf("queue size = %d, want %d", opts.queueSize, queueSize)
	}
}

func TestWithWorkerCountFallsBackForZeroAndNegativeCounts(t *testing.T) {
	t.Parallel()

	for _, count := range []int64{0, -1} {
		if actual := NewOptions(WithWorkerCount(count)).workerCount; actual != defaultWorkerCount() {
			t.Errorf("worker count for %d = %d, want %d", count, actual, defaultWorkerCount())
		}
	}
}

func TestNewQueueRejectsUnsafeSchedulerConfiguration(t *testing.T) {
	worker := &optionTestWorker{}
	q, err := NewQueue(WithWorker(worker), WithQueueSize(0))
	assert.NotNil(t, q)
	assert.NoError(t, err)

	q, err = NewQueue(WithWorker(worker), WithRetryInterval(0))
	assert.Nil(t, q)
	assert.ErrorIs(t, err, ErrInvalidConfiguration)

	q, err = NewQueue(WithWorker(worker), WithQueueSize(-1))
	assert.Nil(t, q)
	assert.ErrorIs(t, err, ErrInvalidConfiguration)
	assert.Panics(t, func() { NewRing(WithQueueSize(-1)) })
}

type optionTestWorker struct{}

func (*optionTestWorker) Queue(core.TaskMessage) error { return nil }
func (*optionTestWorker) Request() (core.TaskMessage, error) {
	return nil, errors.New("unused")
}
func (*optionTestWorker) Run(context.Context, core.TaskMessage) error { return nil }
func (*optionTestWorker) Shutdown() error                             { return nil }

// TestDefaultWorkerCountFollowsGOMAXPROCS sets GOMAXPROCS above the CPU count,
// as a container CPU limit sets it below, and expects the default to follow
// it rather than runtime.NumCPU. It changes process state, so it is not
// parallel.
func TestDefaultWorkerCountFollowsGOMAXPROCS(t *testing.T) {
	want := runtime.NumCPU() + 1
	previous := runtime.GOMAXPROCS(want)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })

	if actual := NewOptions().workerCount; actual != int64(want) {
		t.Errorf("default worker count = %d, want GOMAXPROCS %d", actual, want)
	}
	if actual := NewOptions(WithWorkerCount(0)).workerCount; actual != int64(want) {
		t.Errorf("worker count for 0 = %d, want GOMAXPROCS %d", actual, want)
	}
}
