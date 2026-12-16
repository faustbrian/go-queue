package redisstream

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
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var _ core.DelayedWorker = (*Worker)(nil)

type delayedTestLogger struct {
	mu     sync.Mutex
	errors []string
}

func (l *delayedTestLogger) Errorf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.errors = append(l.errors, fmt.Sprintf(format, args...))
}
func (l *delayedTestLogger) Error(args ...any)     { l.Errorf("%s", fmt.Sprint(args...)) }
func (l *delayedTestLogger) Fatalf(string, ...any) {}
func (l *delayedTestLogger) Fatal(...any)          {}
func (l *delayedTestLogger) Infof(string, ...any)  {}
func (l *delayedTestLogger) Info(...any)           {}
func (l *delayedTestLogger) recorded() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.errors...)
}
func (l *delayedTestLogger) reset()                    { l.mu.Lock(); defer l.mu.Unlock(); l.errors = nil }
func (l *delayedTestLogger) count() int                { return len(l.recorded()) }
func (l *delayedTestLogger) contains(text string) bool { return containsText(l.recorded(), text) }

func containsText(lines []string, text string) bool {
	for _, line := range lines {
		if line == text {
			return true
		}
	}
	return false
}

func newDelayedWorker(t *testing.T, server *miniredis.Miniredis, opts ...Option) (*Worker, *redis.Client) {
	t.Helper()
	options := append([]Option{
		WithAddr(server.Addr()), WithStreamName("jobs"), WithGroup("workers"),
		WithConsumer("worker-1"), WithBlockTime(10 * time.Millisecond),
		WithRequestTimeout(300 * time.Millisecond),
		WithLogger(queue.NewEmptyLogger()),
	}, opts...)
	worker, err := NewWorkerE(options...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = worker.Shutdown() })
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return worker, client
}

func streamLength(t *testing.T, client *redis.Client) int64 {
	t.Helper()
	length, err := client.XLen(t.Context(), "jobs").Result()
	if errors.Is(err, redis.Nil) {
		return 0
	}
	require.NoError(t, err)
	return length
}

func delayedKey(t *testing.T, stream string) string {
	t.Helper()
	key, err := streamqueue.DelayedKey(stream)
	require.NoError(t, err)
	return key
}

// moveDueAt sets the server clock to now and moves one batch of due entries.
func moveDueAt(t *testing.T, server *miniredis.Miniredis, worker *Worker, now time.Time) int64 {
	t.Helper()
	server.SetTime(now)
	moved, _, err := worker.moveDue(t.Context(), delayedKey(t, "jobs"))
	require.NoError(t, err)
	return moved
}

func waitingLength(t *testing.T, client *redis.Client) int64 {
	t.Helper()
	length, err := client.ZCard(t.Context(), delayedKey(t, "jobs")).Result()
	require.NoError(t, err)
	return length
}

func TestRedisQueueAtHoldsTaskUntilItsDueTime(t *testing.T) {
	server := miniredis.RunT(t)
	worker, client := newDelayedWorker(t, server)
	due := time.Date(2030, time.March, 4, 5, 6, 7, 0, time.UTC)
	message := job.NewMessage(rawMessage("later"))

	require.NoError(t, worker.QueueAt(t.Context(), &message, due))

	assert.Zero(t, moveDueAt(t, server, worker, due.Add(-time.Microsecond)),
		"an entry must not move one microsecond before its due time")
	assert.Zero(t, moveDueAt(t, server, worker, due.Add(-time.Millisecond)),
		"an entry must not move before its due time")
	assert.Zero(t, streamLength(t, client))
	assert.Equal(t, int64(1), waitingLength(t, client))

	assert.Equal(t, int64(1), moveDueAt(t, server, worker, due))
	assert.Zero(t, waitingLength(t, client))

	delivery, err := worker.Request()
	require.NoError(t, err)
	assert.Equal(t, []byte("later"), delivery.Payload())
}

func TestRedisWorkerDeliversDueDelayedTaskFromItsReadLoop(t *testing.T) {
	server := miniredis.RunT(t)
	worker, client := newDelayedWorker(t, server)
	future := job.NewMessage(rawMessage("future"))
	past := job.NewMessage(rawMessage("past"))
	require.NoError(t, worker.QueueAt(t.Context(), &future, time.Now().Add(time.Hour)))
	require.NoError(t, worker.QueueAt(t.Context(), &past, time.Now().Add(-time.Second)))

	delivery, err := worker.Request()

	require.NoError(t, err)
	assert.Equal(t, []byte("past"), delivery.Payload())
	_, err = worker.Request()
	require.ErrorIs(t, err, queue.ErrNoTaskInQueue, "the future task must still be waiting")
	assert.Equal(t, int64(1), waitingLength(t, client))
}

func TestRedisQueueAtKeepsIdenticalBodiesAsSeparateEntries(t *testing.T) {
	server := miniredis.RunT(t)
	worker, client := newDelayedWorker(t, server)
	due := time.Date(2030, time.June, 1, 0, 0, 0, 0, time.UTC)
	message := job.NewMessage(rawMessage("same"))

	require.NoError(t, worker.QueueAt(t.Context(), &message, due))
	require.NoError(t, worker.QueueAt(t.Context(), &message, due))
	moved := moveDueAt(t, server, worker, due)

	assert.Equal(t, int64(2), moved)
	assert.Equal(t, int64(2), streamLength(t, client))
}

func TestRedisQueueAtAppliesCapacityToWaitingAndMovedEntries(t *testing.T) {
	server := miniredis.RunT(t)
	worker, client := newDelayedWorker(t, server, WithMaxLength(1), WithDelayedMaxLength(1))
	due := time.Date(2030, time.June, 1, 0, 0, 0, 0, time.UTC)
	message := job.NewMessage(rawMessage("bounded"))

	require.NoError(t, worker.QueueAt(t.Context(), &message, due))
	require.ErrorIs(t, worker.QueueAt(t.Context(), &message, due), queue.ErrDelayStoreFull)

	require.NoError(t, worker.Queue(&message))
	assert.Zero(t, moveDueAt(t, server, worker, due), "a full stream must leave due entries waiting")
	assert.Equal(t, int64(1), waitingLength(t, client))
	assert.Equal(t, int64(1), streamLength(t, client))
}

func TestRedisQueueAtNeverMovesAnEntryBeforeASubMillisecondDueTime(t *testing.T) {
	server := miniredis.RunT(t)
	worker, client := newDelayedWorker(t, server)
	due := time.Date(2030, time.March, 4, 5, 6, 7, 0, time.UTC).Add(1500 * time.Microsecond)
	message := job.NewMessage(rawMessage("half"))

	require.NoError(t, worker.QueueAt(t.Context(), &message, due))

	assert.Zero(t, moveDueAt(t, server, worker, due.Truncate(time.Millisecond)),
		"an entry due at x.5 ms must not move at x ms")
	assert.Equal(t, int64(1), moveDueAt(t, server, worker, due.Truncate(time.Millisecond).Add(time.Millisecond)))
	assert.Equal(t, int64(1), streamLength(t, client))
}

func TestRedisQueueAtRejectsAStreamNameOutsideItsHashSlot(t *testing.T) {
	server := miniredis.RunT(t)
	worker, _ := newDelayedWorker(t, server, WithStreamName("x}y"))
	message := job.NewMessage(rawMessage("later"))

	err := worker.QueueAt(t.Context(), &message, time.Now())

	require.ErrorIs(t, err, queue.ErrUnsupported)
	require.ErrorIs(t, err, streamqueue.ErrDelayedStreamName)
	assert.Nil(t, worker.moveDueDelayed, "a stream without a delay store needs no mover")
	assert.Empty(t, server.Keys(), "nothing may be written for a rejected stream")
}

func TestRedisMoveDueDrainsMoreThanOneBatch(t *testing.T) {
	server := miniredis.RunT(t)
	worker, client := newDelayedWorker(t, server)
	due := time.Date(2030, time.June, 1, 0, 0, 0, 0, time.UTC)
	message := job.NewMessage(rawMessage("bulk"))
	total := int(streamqueue.DelayedMoveBatchSize) + 7
	for range total {
		require.NoError(t, worker.QueueAt(t.Context(), &message, due))
	}

	server.SetTime(due)
	worker.moveDueDelayedEntries(t.Context())

	assert.Equal(t, int64(total), streamLength(t, client))
	assert.Zero(t, waitingLength(t, client))
}

func TestRedisMoveDueAppendsForeignMemberWhole(t *testing.T) {
	server := miniredis.RunT(t)
	worker, client := newDelayedWorker(t, server)
	require.NoError(t, client.ZAdd(t.Context(), delayedKey(t, "jobs"), redis.Z{
		Score: 1, Member: "no-identifier",
	}).Err())

	assert.Equal(t, int64(1), moveDueAt(t, server, worker, time.Now()))
	entries, err := client.XRange(t.Context(), "jobs", "-", "+").Result()
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "no-identifier", entries[0].Values[streamBodyField])
}

func TestRedisMoveDueFailureIsLoggedAndRetriedNextPass(t *testing.T) {
	logger := &delayedTestLogger{}
	calls := 0
	worker := &Worker{
		stop: make(chan struct{}),
		opts: newOptions(WithLogger(logger)),
		moveDueDelayed: func(context.Context) (int64, bool, error) {
			calls++
			return 0, false, errors.New("script failed")
		},
	}

	worker.moveDueDelayedEntries(t.Context())
	worker.moveDueDelayedEntries(t.Context())

	assert.Equal(t, 2, calls)
	assert.Equal(t, 2, logger.count())
	assert.True(t, logger.contains("error while moving due delayed Redis stream entries: script failed"))

	logger.reset()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	worker.moveDueDelayedEntries(canceled)
	assert.Zero(t, logger.count(), "a stopping worker must not report its own cancellation")
}

func TestRedisQueueAtRejectsInvalidAdmission(t *testing.T) {
	server := miniredis.RunT(t)
	message := job.NewMessage(rawMessage("later"))

	for name, test := range map[string]struct {
		ctx  context.Context
		task core.TaskMessage
		at   time.Time
		stop bool
		want error
	}{
		"zero due time": {ctx: context.Background(), task: &message, want: queue.ErrInvalidDueTime},
		"nil context":   {task: &message, at: time.Now(), want: context.Canceled},
		"shut down":     {ctx: context.Background(), task: &message, at: time.Now(), stop: true, want: queue.ErrQueueShutdown},
	} {
		t.Run(name, func(t *testing.T) {
			worker, client := newDelayedWorker(t, server, WithStreamName("jobs"))
			if test.stop {
				require.NoError(t, worker.Shutdown())
			}

			err := worker.QueueAt(test.ctx, test.task, test.at)

			require.ErrorIs(t, err, test.want)
			assert.Zero(t, waitingLength(t, client))
		})
	}
	worker, _ := newDelayedWorker(t, server)
	assert.EqualError(t, worker.QueueAt(t.Context(), nil, time.Now()), "redisstream: task is required")
}

func TestRedisQueueThroughQueueAtDeliversToHandler(t *testing.T) {
	server := miniredis.RunT(t)
	handled := make(chan []byte, 1)
	worker, _ := newDelayedWorker(t, server, WithRunFunc(
		func(_ context.Context, task core.TaskMessage) error {
			handled <- task.Payload()
			return nil
		},
	))
	q, err := queue.NewQueue(queue.WithWorker(worker), queue.WithWorkerCount(1))
	require.NoError(t, err)
	q.Start()
	t.Cleanup(q.Release)

	require.NoError(t, q.QueueAt(t.Context(), rawMessage("via queue"), time.Now()))

	select {
	case payload := <-handled:
		assert.Equal(t, []byte("via queue"), payload)
	case <-time.After(5 * time.Second):
		t.Fatal("delayed task was not handled")
	}
}

func streamBodies(t *testing.T, client *redis.Client) []string {
	t.Helper()
	entries, err := client.XRange(t.Context(), "jobs", "-", "+").Result()
	require.NoError(t, err)
	bodies := make([]string, 0, len(entries))
	for _, entry := range entries {
		body, ok := entry.Values[streamBodyField].(string)
		require.True(t, ok)
		bodies = append(bodies, body)
	}
	return bodies
}

// TestRedisMoveDueBoundsEachCallByBytesAndMovesEveryJob mixes small and large
// payloads under a small byte cap: every move call stays within the cap
// unless it moves a single job, and all due jobs arrive once, in due order.
func TestRedisMoveDueBoundsEachCallByBytesAndMovesEveryJob(t *testing.T) {
	server := miniredis.RunT(t)
	const maxBytes = 4096
	worker, client := newDelayedWorker(t, server, WithDelayedMoveMaxBytes(maxBytes))
	base := time.Date(2030, time.July, 1, 0, 0, 0, 0, time.UTC)
	var want []string
	for index := range 30 {
		size := 100
		if index%3 == 0 {
			size = 1500
		}
		message := job.NewMessage(rawMessage(fmt.Sprintf("%02d:%s", index, strings.Repeat("x", size))))
		require.NoError(t, worker.QueueAt(t.Context(), &message, base.Add(time.Duration(index)*time.Second)))
		want = append(want, string(message.Bytes()))
	}
	server.SetTime(base.Add(time.Hour))

	calls := 0
	for {
		before := len(streamBodies(t, client))
		moved, more, err := worker.moveDue(t.Context(), delayedKey(t, "jobs"))
		require.NoError(t, err)
		calls++
		added := streamBodies(t, client)[before:]
		require.Len(t, added, int(moved))
		size := 0
		for _, body := range added {
			size += len(body)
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
	assert.Equal(t, want, streamBodies(t, client), "every job moves once, in due order")
	assert.Zero(t, waitingLength(t, client))
}

func TestRedisMoveDueMovesAJobLargerThanTheByteCapOnItsOwn(t *testing.T) {
	server := miniredis.RunT(t)
	worker, client := newDelayedWorker(t, server, WithDelayedMoveMaxBytes(64))
	due := time.Date(2030, time.July, 1, 0, 0, 0, 0, time.UTC)
	large := job.NewMessage(rawMessage(strings.Repeat("L", 500)))
	small := job.NewMessage(rawMessage("small"))
	require.NoError(t, worker.QueueAt(t.Context(), &large, due))
	require.NoError(t, worker.QueueAt(t.Context(), &small, due.Add(time.Second)))
	server.SetTime(due.Add(time.Minute))

	moved, more, err := worker.moveDue(t.Context(), delayedKey(t, "jobs"))
	require.NoError(t, err)
	assert.Equal(t, int64(1), moved, "an oversized job still moves, alone")
	assert.True(t, more)
	moved, more, err = worker.moveDue(t.Context(), delayedKey(t, "jobs"))
	require.NoError(t, err)
	assert.Equal(t, int64(1), moved)
	assert.False(t, more)
	assert.Equal(t, []string{string(large.Bytes()), string(small.Bytes())}, streamBodies(t, client))
}

func TestRedisDelayedMoveMaxBytesMustBePositive(t *testing.T) {
	for _, value := range []int64{0, -1} {
		_, err := NewWorkerE(WithAddr("127.0.0.1:1"), WithDelayedMoveMaxBytes(value))
		require.ErrorIs(t, err, queue.ErrInvalidConfiguration, "value %d", value)
	}
}

// TestRedisOnePassMovesEveryLargeDueJob runs one mover pass with jobs larger
// than half the byte bound, so every call moves a single job: the pass must
// keep calling while the script reports more and empty the delay store.
func TestRedisOnePassMovesEveryLargeDueJob(t *testing.T) {
	server := miniredis.RunT(t)
	worker, client := newDelayedWorker(t, server, WithDelayedMoveMaxBytes(4096))
	due := time.Date(2030, time.July, 1, 0, 0, 0, 0, time.UTC)
	for index := range 12 {
		message := job.NewMessage(rawMessage(fmt.Sprintf("%02d:%s", index, strings.Repeat("y", 3000))))
		require.NoError(t, worker.QueueAt(t.Context(), &message, due))
	}
	server.SetTime(due)

	worker.moveDueDelayedEntries(t.Context())

	assert.Zero(t, waitingLength(t, client), "one pass must drain every due job")
	assert.Equal(t, int64(12), streamLength(t, client))
}

// TestRedisMoveDueAllowsABatchThatExactlyFillsTheByteBound moves two jobs
// whose bodies add up to exactly the bound in one call.
func TestRedisMoveDueAllowsABatchThatExactlyFillsTheByteBound(t *testing.T) {
	server := miniredis.RunT(t)
	first := job.NewMessage(rawMessage("first"))
	second := job.NewMessage(rawMessage("second job"))
	exact := int64(len(first.Bytes()) + len(second.Bytes()))
	worker, client := newDelayedWorker(t, server, WithDelayedMoveMaxBytes(exact))
	due := time.Date(2030, time.July, 1, 0, 0, 0, 0, time.UTC)
	require.NoError(t, worker.QueueAt(t.Context(), &first, due))
	require.NoError(t, worker.QueueAt(t.Context(), &second, due.Add(time.Second)))
	server.SetTime(due.Add(time.Minute))

	moved, more, err := worker.moveDue(t.Context(), delayedKey(t, "jobs"))

	require.NoError(t, err)
	assert.Equal(t, int64(2), moved, "a batch exactly at the bound is allowed")
	assert.False(t, more)
	assert.Equal(t, int64(2), streamLength(t, client))
}

// TestRedisFarFutureDelayedJobsDoNotBlockReadyEnqueues fills a delay store
// larger than the stream cap with far-future jobs: ready enqueues still
// succeed, and only the delay store's own cap rejects more delayed jobs.
func TestRedisFarFutureDelayedJobsDoNotBlockReadyEnqueues(t *testing.T) {
	server := miniredis.RunT(t)
	worker, client := newDelayedWorker(t, server, WithMaxLength(5), WithDelayedMaxLength(20))
	farFuture := time.Now().AddDate(1, 0, 0)
	message := job.NewMessage(rawMessage("later"))

	for index := range 20 {
		require.NoError(t, worker.QueueAt(t.Context(), &message, farFuture), "delayed job %d", index)
	}
	ready := job.NewMessage(rawMessage("now"))
	require.NoError(t, worker.Queue(&ready), "far-future jobs must not fill the ready stream's cap")

	err := worker.QueueAt(t.Context(), &message, farFuture)
	require.ErrorIs(t, err, queue.ErrDelayStoreFull)
	require.ErrorIs(t, err, queue.ErrMaxCapacity, "the distinct error still matches the capacity sentinel")
	assert.Equal(t, int64(20), waitingLength(t, client))
	assert.Equal(t, int64(1), streamLength(t, client))
}

func TestRedisStatsReportDelayedDepthAndMovedJobs(t *testing.T) {
	server := miniredis.RunT(t)
	worker, client := newDelayedWorker(t, server)
	require.NoError(t, client.XGroupCreateMkStream(t.Context(), "jobs", "workers", "$").Err())
	due := time.Date(2030, time.August, 1, 0, 0, 0, 0, time.UTC)
	message := job.NewMessage(rawMessage("job"))
	for range 3 {
		require.NoError(t, worker.QueueAt(t.Context(), &message, due))
	}
	for range 2 {
		require.NoError(t, worker.QueueAt(t.Context(), &message, due.AddDate(1, 0, 0)))
	}
	server.SetTime(due)

	worker.moveDueDelayedEntries(t.Context())
	stats, err := worker.Stats(t.Context())

	require.NoError(t, err)
	assert.Equal(t, int64(2), stats.DelayedDepth)
	assert.Equal(t, uint64(3), stats.DelayedMoved)
}

func TestRedisDelayedMaxLengthDefaultsAndValidation(t *testing.T) {
	assert.Equal(t, streamqueue.DefaultDelayedMaxLength, newOptions().delayedMaxLength)
	_, err := NewWorkerE(WithAddr("127.0.0.1:1"), WithDelayedMaxLength(-1))
	require.ErrorIs(t, err, queue.ErrInvalidConfiguration)
}

func TestRedisStatsReportsADelayStoreDepthFailure(t *testing.T) {
	depthErr := errors.New("zcard failed")
	worker := &Worker{
		opts: newOptions(WithStreamName("jobs"), WithGroup("workers")),
		readGroups: func(context.Context, string) ([]redis.XInfoGroup, error) {
			return []redis.XInfoGroup{{Name: "workers"}}, nil
		},
		delayedDepth: func(context.Context) (int64, error) { return 0, depthErr },
	}

	stats, err := worker.Stats(t.Context())

	require.ErrorIs(t, err, depthErr)
	assert.Equal(t, Stats{}, stats)
}

// TestRedisDelayedMaxLengthZeroIsUnbounded fills the delay store to the
// default capacity in one cheap command: a default worker then rejects the
// next delayed job, and a worker with WithDelayedMaxLength(0) accepts it.
func TestRedisDelayedMaxLengthZeroIsUnbounded(t *testing.T) {
	server := miniredis.RunT(t)
	bounded, client := newDelayedWorker(t, server)
	unbounded, _ := newDelayedWorker(t, server, WithDelayedMaxLength(0))
	members := make([]redis.Z, streamqueue.DefaultDelayedMaxLength)
	for index := range members {
		members[index] = redis.Z{Score: 1, Member: fmt.Sprintf("%032x:filler", index)}
	}
	require.NoError(t, client.ZAdd(t.Context(), delayedKey(t, "jobs"), members...).Err())
	message := job.NewMessage(rawMessage("one more"))
	farFuture := time.Now().AddDate(1, 0, 0)

	require.ErrorIs(t, bounded.QueueAt(t.Context(), &message, farFuture), queue.ErrDelayStoreFull)
	require.NoError(t, unbounded.QueueAt(t.Context(), &message, farFuture))
	assert.Equal(t, streamqueue.DefaultDelayedMaxLength+1, waitingLength(t, client))
}
