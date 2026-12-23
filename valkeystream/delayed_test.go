package valkeystream

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	queue "github.com/faustbrian/go-queue/v2"
	"github.com/faustbrian/go-queue/v2/core"
	"github.com/faustbrian/go-queue/v2/internal/streamqueue"
	"github.com/faustbrian/go-queue/v2/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	valkey "github.com/valkey-io/valkey-go"
)

var _ core.DelayedWorker = (*Worker)(nil)

// newMiniredisDelayedWorker builds a worker over the native transport with a
// short delay poll interval, which only tests can select.
func newMiniredisDelayedWorker(t *testing.T, server *miniredis.Miniredis) *Worker {
	t.Helper()
	opts, err := newOptions(
		WithAddress(server.Addr()), WithStreamName("jobs"), WithGroup("workers"),
		WithConsumer("worker-1"), WithBlockTime(10*time.Millisecond),
		WithRequestTimeout(50*time.Millisecond), WithReclaim(time.Hour, time.Hour, 1),
		WithLogger(queue.NewEmptyLogger()),
	)
	require.NoError(t, err)
	opts.delayedPollInterval = 10 * time.Millisecond
	client, err := valkey.NewClient(nativeClientOptions(opts))
	require.NoError(t, err)
	transport := newNativeTransport(client, opts.maxLength, job.DefaultMaxMessageBytes)
	require.NoError(t, transport.EnsureGroup(t.Context(), opts.stream, opts.group))
	worker := newWorkerForTransport(opts, transport)
	t.Cleanup(func() { _ = worker.Shutdown() })
	return worker
}

func TestValkeyWorkerHoldsDelayedTaskUntilDueTime(t *testing.T) {
	server := miniredis.RunT(t)
	worker := newMiniredisDelayedWorker(t, server)
	message := job.NewMessage(rawMessage("later"))
	due := time.Now().Add(300 * time.Millisecond)

	require.NoError(t, worker.QueueAt(t.Context(), &message, due))

	for time.Until(due) > 100*time.Millisecond {
		_, err := worker.Request()
		require.ErrorIs(t, err, queue.ErrNoTaskInQueue, "task delivered before its due time")
	}
	var delivery core.TaskMessage
	require.Eventually(t, func() bool {
		var err error
		delivery, err = worker.Request()
		return err == nil
	}, 5*time.Second, time.Millisecond)
	assert.False(t, time.Now().Before(due), "task delivered before its due time")
	assert.Equal(t, []byte("later"), delivery.Payload())
	stats, err := worker.Stats(t.Context())
	require.NoError(t, err)
	assert.Equal(t, uint64(1), stats.Enqueued)
}

func TestValkeyPublisherQueueAtStoresEncodedJobInDelayStore(t *testing.T) {
	server := miniredis.RunT(t)
	publisher, err := NewPublisherE(WithAddress(server.Addr()), WithStreamName("jobs"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = publisher.Shutdown() })
	due := time.Date(2030, time.May, 6, 7, 8, 9, 0, time.UTC)

	require.NoError(t, publisher.QueueAt(
		t.Context(), rawMessage("payload"), due, job.AllowOption{}.WithTimeout(time.Minute),
	))

	assert.False(t, server.Exists("jobs"), "a delayed job must not reach the stream early")
	key, err := streamqueue.DelayedKey("jobs")
	require.NoError(t, err)
	members, err := server.ZMembers(key)
	require.NoError(t, err)
	require.Len(t, members, 1)
	score, err := server.ZScore(key, members[0])
	require.NoError(t, err)
	assert.Equal(t, float64(due.UnixMilli()), score)
	_, body, ok := strings.Cut(members[0], ":")
	require.True(t, ok)
	queued, err := job.DecodeE([]byte(body), job.DefaultMaxMessageBytes)
	require.NoError(t, err)
	assert.Equal(t, []byte("payload"), queued.Payload())
	assert.Equal(t, time.Minute, queued.Timeout)
}

func TestValkeyPublisherQueueAtRejectsInvalidAdmission(t *testing.T) {
	server := miniredis.RunT(t)
	publisher, err := NewPublisherE(WithAddress(server.Addr()), WithStreamName("jobs"), WithDelayedMaxLength(1))
	require.NoError(t, err)

	assert.ErrorIs(t, publisher.QueueAt(t.Context(), rawMessage("x"), time.Time{}), queue.ErrInvalidDueTime)
	assert.ErrorIs(t, publisher.QueueAt(nilContext(), rawMessage("x"), time.Now()), context.Canceled)
	assert.ErrorIs(t, publisher.QueueAt(t.Context(), rawMessage("x"), time.Now(),
		job.AllowOption{}.WithRetryCount(-1)), job.ErrInvalidMessage)
	assert.EqualError(t, publisher.QueueAt(t.Context(), nil, time.Now()), "valkeystream: queued message is required")
	require.NoError(t, publisher.QueueAt(t.Context(), rawMessage("x"), time.Now()))
	assert.ErrorIs(t, publisher.QueueAt(t.Context(), rawMessage("x"), time.Now()), queue.ErrDelayStoreFull)
	require.NoError(t, publisher.Shutdown())
	assert.ErrorIs(t, publisher.QueueAt(t.Context(), rawMessage("x"), time.Now()), queue.ErrQueueShutdown)
}

func TestValkeyWorkerQueueAtRequiresDelayStore(t *testing.T) {
	worker := newWorkerForTransport(defaultWorkerOptions(t), newFakeTransport(streamqueue.Delivery{}))
	t.Cleanup(func() { _ = worker.Shutdown() })
	message := job.NewMessage(rawMessage("later"))

	assert.ErrorIs(t, worker.QueueAt(t.Context(), &message, time.Now()), queue.ErrUnsupported)
	assert.EqualError(t, worker.QueueAt(t.Context(), nil, time.Now()), "valkeystream: task is required")
	require.NoError(t, worker.Shutdown())
	assert.ErrorIs(t, worker.QueueAt(t.Context(), &message, time.Now()), queue.ErrQueueShutdown)
	stats := worker.metrics.enqueued.Load()
	assert.Zero(t, stats)
}

func TestValkeyQueueAtRejectsAStreamNameOutsideItsHashSlot(t *testing.T) {
	server := miniredis.RunT(t)
	publisher, err := NewPublisherE(WithAddress(server.Addr()), WithStreamName("{}jobs"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = publisher.Shutdown() })

	err = publisher.QueueAt(t.Context(), rawMessage("later"), time.Now())

	require.ErrorIs(t, err, queue.ErrUnsupported)
	require.ErrorIs(t, err, streamqueue.ErrDelayedStreamName)
	assert.Empty(t, server.Keys(), "nothing may be written for a rejected stream")
	assert.False(t, delayedStreamSupported("{}jobs"), "a worker of this stream must not start a mover")
	assert.True(t, delayedStreamSupported("jobs"))
}

func TestValkeyWorkerStartsNoMoverForAnUnsupportedStream(t *testing.T) {
	opts := defaultWorkerOptions(t)
	opts.stream = "{}jobs"
	opts.delayedPollInterval = time.Millisecond
	transport := &fakeDelayedTransport{fakeTransport: newFakeTransport(streamqueue.Delivery{})}

	worker := newWorkerForTransport(opts, transport)
	time.Sleep(50 * time.Millisecond)
	require.NoError(t, worker.Shutdown())

	assert.Zero(t, transport.callCount(), "a stream without a delay store must never be moved")
}

// Without a delay store the worker moves nothing, reads no delayed depth and
// rejects QueueAt, so it touches no key but its streams.
func TestValkeyWorkerWithoutDelayedStoreTouchesOnlyItsStreams(t *testing.T) {
	opts := defaultWorkerOptions(t)
	require.NoError(t, WithoutDelayedStore()(&opts))
	opts.delayedPollInterval = time.Millisecond
	transport := &fakeDelayedTransport{
		fakeTransport: newFakeTransport(streamqueue.Delivery{}),
		depthErr:      errors.New("NOPERM delayed key"),
	}

	worker := newWorkerForTransport(opts, transport)
	time.Sleep(50 * time.Millisecond)
	stats, err := worker.Stats(t.Context())
	require.NoError(t, err)
	assert.Zero(t, stats.DelayedDepth)
	task := job.NewTask(nil)
	assert.ErrorIs(t, worker.QueueAt(t.Context(), &task, time.Now().Add(time.Minute)), queue.ErrUnsupported)
	require.NoError(t, worker.Shutdown())

	assert.Zero(t, transport.callCount(), "a worker without a delay store must never move delayed jobs")
}

// A Publisher without a delay store rejects QueueAt before any command.
func TestValkeyPublisherWithoutDelayedStoreRejectsQueueAt(t *testing.T) {
	opts := defaultWorkerOptions(t)
	require.NoError(t, WithoutDelayedStore()(&opts))
	transport := &fakeDelayedTransport{fakeTransport: newFakeTransport(streamqueue.Delivery{})}
	err := scheduleDelayed(t.Context(), transport, opts, time.Now().Add(time.Minute), []byte("job"))
	assert.ErrorIs(t, err, queue.ErrUnsupported)
}

// fakeMove is one scripted MoveDueDelayed result.
type fakeMove struct {
	moved int64
	more  bool
}

type fakeDelayedTransport struct {
	*fakeTransport
	mu       sync.Mutex
	moves    []fakeMove
	calls    int
	maxBytes []int64
	depth    int64
	depthErr error
}

func (t *fakeDelayedTransport) DelayedDepth(context.Context, string) (int64, error) {
	return t.depth, t.depthErr
}

func (*fakeDelayedTransport) ScheduleDelayed(context.Context, string, int64, time.Time, []byte) error {
	return nil
}

func (t *fakeDelayedTransport) MoveDueDelayed(
	_ context.Context, _ string, _ int64, maxBytes int64,
) (int64, bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.calls++
	t.maxBytes = append(t.maxBytes, maxBytes)
	if len(t.moves) == 0 {
		return 0, false, errors.New("move failed")
	}
	move := t.moves[0]
	t.moves = t.moves[1:]
	return move.moved, move.more, nil
}

func (t *fakeDelayedTransport) callCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.calls
}

func (t *fakeDelayedTransport) recordedMaxBytes() []int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]int64(nil), t.maxBytes...)
}

func TestValkeyMoveDueDelayedDrainsFullBatchesAndLogsFailures(t *testing.T) {
	logger := &countingLogger{}
	opts := defaultWorkerOptions(t)
	opts.logger = logger
	opts.delayedPollInterval = time.Hour
	transport := &fakeDelayedTransport{
		fakeTransport: newFakeTransport(streamqueue.Delivery{}),
		moves: []fakeMove{
			{moved: streamqueue.DelayedMoveBatchSize, more: true},
			{moved: streamqueue.DelayedMoveBatchSize, more: true},
			{moved: 3},
		},
	}

	worker := newWorkerForTransport(opts, transport)
	t.Cleanup(func() { _ = worker.Shutdown() })

	require.Eventually(t, func() bool { return transport.callCount() == 3 }, 5*time.Second, time.Millisecond,
		"the first pass must continue while each batch is full and stop after a short one")
	assert.Zero(t, logger.errors.Load())

	worker.moveDueDelayed(transport)
	assert.Equal(t, 4, transport.callCount())
	assert.Equal(t, int32(1), logger.errors.Load())
}

// nilContext returns a nil context, the rejected input under test.
func nilContext() context.Context {
	var ctx context.Context
	return ctx
}

// TestValkeyMoveDueDelayedBoundsEachCallByBytes moves mixed small and large
// due jobs under a small byte cap: each call stays within the cap unless it
// moves one job, and every job arrives once, in due order.
func TestValkeyMoveDueDelayedBoundsEachCallByBytes(t *testing.T) {
	server := miniredis.RunT(t)
	opts, err := newOptions(WithAddress(server.Addr()), WithStreamName("jobs"))
	require.NoError(t, err)
	client, err := valkey.NewClient(nativeClientOptions(opts))
	require.NoError(t, err)
	transport := newNativeTransport(client, opts.maxLength, job.DefaultMaxMessageBytes)
	t.Cleanup(func() { _ = transport.Close() })
	const maxBytes = 4096
	base := time.Date(2030, time.July, 1, 0, 0, 0, 0, time.UTC)
	var want []string
	for index := range 30 {
		size := 100
		if index%3 == 0 {
			size = 1500
		}
		message := job.NewMessage(rawMessage(fmt.Sprintf("%02d:%s", index, strings.Repeat("x", size))))
		require.NoError(t, transport.ScheduleDelayed(
			t.Context(), "jobs", opts.maxLength, base.Add(time.Duration(index)*time.Second), message.Bytes(),
		))
		want = append(want, string(message.Bytes()))
	}
	server.SetTime(base.Add(time.Hour))

	var got []string
	calls := 0
	for {
		moved, more, err := transport.MoveDueDelayed(t.Context(), "jobs", 10_000, maxBytes)
		require.NoError(t, err)
		calls++
		entries, err := server.Stream("jobs")
		require.NoError(t, err)
		added := entries[len(got):]
		require.Len(t, added, int(moved))
		size := 0
		for _, entry := range added {
			size += len(entry.Values[1])
			got = append(got, entry.Values[1])
		}
		if moved > 1 {
			assert.LessOrEqual(t, size, maxBytes, "call %d moved %d bytes", calls, size)
		}
		if !more {
			break
		}
		require.Less(t, calls, 100, "the mover did not finish")
	}
	assert.Greater(t, calls, 1, "the byte cap must split the due jobs over several calls")
	assert.Equal(t, want, got, "every job moves once, in due order")
}

func TestValkeyDelayedMoveMaxBytesMustBePositive(t *testing.T) {
	for _, value := range []int64{0, -1} {
		_, err := newOptions(WithAddress("127.0.0.1:6379"), WithDelayedMoveMaxBytes(value))
		require.ErrorIs(t, err, ErrInvalidConfiguration, "value %d", value)
	}
	opts, err := newOptions(WithAddress("127.0.0.1:6379"))
	require.NoError(t, err)
	assert.Equal(t, streamqueue.DefaultDelayedMoveMaxBytes, opts.delayedMoveMaxBytes)
}

// TestValkeyMoverFollowsMoreAndPassesTheByteBound scripts byte-limited batches
// that move one job each and report more: one pass must keep calling until the
// transport reports nothing left, passing the configured byte bound each time.
func TestValkeyMoverFollowsMoreAndPassesTheByteBound(t *testing.T) {
	opts := defaultWorkerOptions(t)
	opts.delayedPollInterval = time.Hour
	opts.delayedMoveMaxBytes = 12345
	transport := &fakeDelayedTransport{
		fakeTransport: newFakeTransport(streamqueue.Delivery{}),
		moves:         []fakeMove{{moved: 1, more: true}, {moved: 1, more: true}, {moved: 1}},
	}

	worker := newWorkerForTransport(opts, transport)
	t.Cleanup(func() { _ = worker.Shutdown() })

	require.Eventually(t, func() bool { return transport.callCount() == 3 }, 5*time.Second, time.Millisecond,
		"a pass must keep moving while batches stop short at the byte bound")
	assert.Equal(t, []int64{12345, 12345, 12345}, transport.recordedMaxBytes())
}

// TestValkeyOnePassMovesEveryLargeDueJob drives one real mover pass over jobs
// larger than half the byte bound and requires the delay store to empty.
func TestValkeyOnePassMovesEveryLargeDueJob(t *testing.T) {
	server := miniredis.RunT(t)
	opts, err := newOptions(WithAddress(server.Addr()), WithStreamName("jobs"), WithDelayedMoveMaxBytes(4096),
		WithBlockTime(10*time.Millisecond), WithRequestTimeout(50*time.Millisecond), WithLogger(queue.NewEmptyLogger()))
	require.NoError(t, err)
	opts.delayedPollInterval = time.Hour
	client, err := valkey.NewClient(nativeClientOptions(opts))
	require.NoError(t, err)
	transport := newNativeTransport(client, opts.maxLength, job.DefaultMaxMessageBytes)
	require.NoError(t, transport.EnsureGroup(t.Context(), opts.stream, opts.group))
	due := time.Date(2030, time.July, 1, 0, 0, 0, 0, time.UTC)
	for index := range 12 {
		message := job.NewMessage(rawMessage(fmt.Sprintf("%02d:%s", index, strings.Repeat("y", 3000))))
		require.NoError(t, transport.ScheduleDelayed(t.Context(), "jobs", opts.maxLength, due, message.Bytes()))
	}
	worker := newWorkerForTransport(opts, transport)
	t.Cleanup(func() { _ = worker.Shutdown() })
	server.SetTime(due)

	worker.moveDueDelayed(transport)

	key, err := streamqueue.DelayedKey("jobs")
	require.NoError(t, err)
	assert.False(t, server.Exists(key), "one pass must drain every due job")
	entries, err := server.Stream("jobs")
	require.NoError(t, err)
	assert.Len(t, entries, 12)
}

func TestValkeyMoveDueDelayedAllowsABatchThatExactlyFillsTheByteBound(t *testing.T) {
	server := miniredis.RunT(t)
	opts, err := newOptions(WithAddress(server.Addr()), WithStreamName("jobs"))
	require.NoError(t, err)
	client, err := valkey.NewClient(nativeClientOptions(opts))
	require.NoError(t, err)
	transport := newNativeTransport(client, opts.maxLength, job.DefaultMaxMessageBytes)
	t.Cleanup(func() { _ = transport.Close() })
	first := job.NewMessage(rawMessage("first"))
	second := job.NewMessage(rawMessage("second job"))
	due := time.Date(2030, time.July, 1, 0, 0, 0, 0, time.UTC)
	require.NoError(t, transport.ScheduleDelayed(t.Context(), "jobs", opts.maxLength, due, first.Bytes()))
	require.NoError(t, transport.ScheduleDelayed(t.Context(), "jobs", opts.maxLength, due.Add(time.Second), second.Bytes()))
	server.SetTime(due.Add(time.Minute))

	moved, more, err := transport.MoveDueDelayed(t.Context(), "jobs", opts.maxLength,
		int64(len(first.Bytes())+len(second.Bytes())))

	require.NoError(t, err)
	assert.Equal(t, int64(2), moved, "a batch exactly at the bound is allowed")
	assert.False(t, more)
}

// TestValkeyFarFutureDelayedJobsDoNotBlockReadyEnqueues fills a delay store
// larger than the stream cap with far-future jobs: ready enqueues still
// succeed, and only the delay store's own cap rejects more delayed jobs.
func TestValkeyFarFutureDelayedJobsDoNotBlockReadyEnqueues(t *testing.T) {
	server := miniredis.RunT(t)
	publisher, err := NewPublisherE(WithAddress(server.Addr()), WithStreamName("jobs"),
		WithMaxLength(5), WithDelayedMaxLength(20))
	require.NoError(t, err)
	t.Cleanup(func() { _ = publisher.Shutdown() })
	farFuture := time.Now().AddDate(1, 0, 0)

	for index := range 20 {
		require.NoError(t, publisher.QueueAt(t.Context(), rawMessage("later"), farFuture), "delayed job %d", index)
	}
	require.NoError(t, publisher.Queue(rawMessage("now")), "far-future jobs must not fill the ready stream's cap")

	err = publisher.QueueAt(t.Context(), rawMessage("later"), farFuture)
	require.ErrorIs(t, err, queue.ErrDelayStoreFull)
	require.ErrorIs(t, err, queue.ErrMaxCapacity, "the distinct error still matches the capacity sentinel")
	key, err := streamqueue.DelayedKey("jobs")
	require.NoError(t, err)
	members, err := server.ZMembers(key)
	require.NoError(t, err)
	assert.Len(t, members, 20)
}

func TestValkeyStatsReportDelayedDepthAndMovedJobs(t *testing.T) {
	server := miniredis.RunT(t)
	worker := newMiniredisDelayedWorker(t, server)
	message := job.NewMessage(rawMessage("job"))
	for range 3 {
		require.NoError(t, worker.QueueAt(t.Context(), &message, time.Now().Add(-time.Second)))
	}
	for range 2 {
		require.NoError(t, worker.QueueAt(t.Context(), &message, time.Now().AddDate(1, 0, 0)))
	}

	require.Eventually(t, func() bool {
		stats, err := worker.Stats(t.Context())
		return err == nil && stats.DelayedMoved == 3 && stats.DelayedDepth == 2
	}, 5*time.Second, 10*time.Millisecond)
}

func TestValkeyDelayedMaxLengthDefaultsAndValidation(t *testing.T) {
	opts, err := newOptions(WithAddress("127.0.0.1:6379"))
	require.NoError(t, err)
	assert.Equal(t, streamqueue.DefaultDelayedMaxLength, opts.delayedMaxLength)
	for _, value := range []int64{0, -1} {
		_, err := newOptions(WithAddress("127.0.0.1:6379"), WithDelayedMaxLength(value))
		require.ErrorIs(t, err, ErrInvalidConfiguration, "value %d", value)
	}
}

func TestValkeyStatsReportsADelayStoreDepthFailure(t *testing.T) {
	opts := defaultWorkerOptions(t)
	opts.delayedPollInterval = time.Hour
	depthErr := errors.New("zcard failed")
	transport := &fakeDelayedTransport{
		fakeTransport: newFakeTransport(streamqueue.Delivery{}),
		moves:         []fakeMove{{}},
		depthErr:      depthErr,
	}
	worker := newWorkerForTransport(opts, transport)
	t.Cleanup(func() { _ = worker.Shutdown() })

	stats, err := worker.Stats(t.Context())

	require.ErrorIs(t, err, depthErr)
	assert.Equal(t, Stats{}, stats)
}
