package queuetest_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	queue "github.com/faustbrian/go-queue/v2"
	"github.com/faustbrian/go-queue/v2/job"
	"github.com/faustbrian/go-queue/v2/management"
	"github.com/faustbrian/go-queue/v2/queuetest"
	"github.com/faustbrian/go-queue/v2/typed"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type welcomeEmail struct {
	Address string `json:"address"`
}

type refund struct {
	Order string `json:"order"`
}

var (
	sendWelcome = typed.Define[welcomeEmail]("send-welcome")
	issueRefund = typed.Define[refund]("issue-refund")
)

// spyT records assertion failures instead of failing the real test, so the
// assertions' own failure behavior can be checked.
type spyT struct {
	testing.TB
	mu       sync.Mutex
	failures []string
}

func (s *spyT) Helper() {}

func (s *spyT) Errorf(format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failures = append(s.failures, fmt.Sprintf(format, args...))
}

func (s *spyT) failed() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.failures...)
}

func newSpy(t *testing.T) *spyT { return &spyT{TB: t} }

type rawMessage []byte

func (m rawMessage) Bytes() []byte { return m }

func TestRecorderStandsInForTheQueuePublisher(t *testing.T) {
	recorder := queuetest.NewRecorder()
	at := time.Date(2031, time.March, 1, 0, 0, 0, 0, time.UTC)

	require.NoError(t, typed.Dispatch(t.Context(), recorder, sendWelcome, welcomeEmail{Address: "a@example.com"}))
	require.NoError(t, typed.Dispatch(t.Context(), recorder, sendWelcome, welcomeEmail{Address: "b@example.com"},
		typed.DelayUntil(at), typed.WithOptions(job.AllowOption{}.WithRetryCount(2))))
	require.NoError(t, recorder.Queue(rawMessage("untyped")))

	pushed := recorder.Pushed()
	require.Len(t, pushed, 3)
	assert.Equal(t, "send-welcome", pushed[0].Job)
	assert.True(t, pushed[0].At.IsZero())
	assert.Equal(t, at, pushed[1].At)
	require.NotNil(t, pushed[1].Options.RetryCount)
	assert.Equal(t, int64(2), *pushed[1].Options.RetryCount)
	assert.Empty(t, pushed[2].Job)
	assert.Equal(t, []byte("untyped"), pushed[2].Body)

	values, records := queuetest.PushedJobs(t, recorder, sendWelcome)
	assert.Equal(t, []welcomeEmail{{Address: "a@example.com"}, {Address: "b@example.com"}}, values)
	assert.Len(t, records, 2)
}

func TestRecorderCopiesTheMessageBody(t *testing.T) {
	recorder := queuetest.NewRecorder()
	body := []byte("original")

	require.NoError(t, recorder.Queue(rawMessage(body)))
	copy(body, "mutated!")

	assert.Equal(t, []byte("original"), recorder.Pushed()[0].Body)
}

func TestAssertPushedPassesAndFailsOnTheRecordedJobs(t *testing.T) {
	recorder := queuetest.NewRecorder()
	require.NoError(t, typed.Dispatch(t.Context(), recorder, sendWelcome, welcomeEmail{Address: "a@example.com"}))
	matchA := func(email welcomeEmail) bool { return email.Address == "a@example.com" }
	matchB := func(email welcomeEmail) bool { return email.Address == "b@example.com" }

	passing := newSpy(t)
	assert.True(t, queuetest.AssertPushed(passing, recorder, sendWelcome))
	assert.True(t, queuetest.AssertPushed(passing, recorder, sendWelcome, matchA))
	assert.True(t, queuetest.AssertPushedTimes(passing, recorder, sendWelcome, 1))
	assert.True(t, queuetest.AssertPushedTimes(passing, recorder, sendWelcome, 1, matchA))
	assert.True(t, queuetest.AssertNotPushed(passing, recorder, issueRefund))
	assert.True(t, queuetest.AssertNotPushed(passing, recorder, sendWelcome, matchB))
	assert.Empty(t, passing.failed())

	failing := newSpy(t)
	assert.False(t, queuetest.AssertPushed(failing, recorder, issueRefund))
	assert.False(t, queuetest.AssertPushed(failing, recorder, sendWelcome, matchB))
	assert.False(t, queuetest.AssertPushed(failing, recorder, sendWelcome, matchA, matchB))
	assert.False(t, queuetest.AssertPushedTimes(failing, recorder, sendWelcome, 2))
	assert.False(t, queuetest.AssertNotPushed(failing, recorder, sendWelcome))
	assert.False(t, queuetest.AssertNothingPushed(failing, recorder))
	assert.Equal(t, []string{
		`queuetest: job "issue-refund" was not pushed; pushed [send-welcome]`,
		`queuetest: job "send-welcome" was pushed 1 times but no payload matched`,
		`queuetest: job "send-welcome" was pushed 1 times but no payload matched`,
		`queuetest: job "send-welcome" was pushed 1 times, want 2`,
		`queuetest: job "send-welcome" was pushed 1 times, want 0`,
		`queuetest: want nothing pushed, got 1 messages [send-welcome]`,
	}, failing.failed())
}

func TestAssertNothingPushedCountsUntypedMessagesAndReset(t *testing.T) {
	recorder := queuetest.NewRecorder()
	spy := newSpy(t)
	assert.True(t, queuetest.AssertNothingPushed(spy, recorder))

	require.NoError(t, recorder.Queue(rawMessage("untyped")))
	assert.False(t, queuetest.AssertNothingPushed(spy, recorder))
	assert.Equal(t, []string{"queuetest: want nothing pushed, got 1 messages [(untyped)]"}, spy.failed())

	recorder.Reset()
	assert.True(t, queuetest.AssertNothingPushed(newSpy(t), recorder))
}

func TestPushedJobsReportsAPayloadOfTheWrongShape(t *testing.T) {
	recorder := queuetest.NewRecorder()
	require.NoError(t, recorder.Queue(rawMessage(`{"v":1,"job":"send-welcome","payload":{"address":42}}`)))
	spy := newSpy(t)

	values, _ := queuetest.PushedJobs(spy, recorder, sendWelcome)

	assert.Empty(t, values)
	require.Len(t, spy.failed(), 1)
	assert.Contains(t, spy.failed()[0], `queuetest: decode pushed job "send-welcome" payload`)
}

func TestRecorderFailWithRejectsAdmissionWithoutRecording(t *testing.T) {
	recorder := queuetest.NewRecorder()
	unavailable := errors.New("broker unavailable")
	recorder.FailWith(unavailable)

	err := typed.Dispatch(t.Context(), recorder, sendWelcome, welcomeEmail{})
	delayedErr := typed.Dispatch(t.Context(), recorder, sendWelcome, welcomeEmail{}, typed.WithDelay(time.Minute))

	require.ErrorIs(t, err, unavailable)
	require.ErrorIs(t, delayedErr, unavailable)
	assert.True(t, queuetest.AssertNothingPushed(t, recorder))

	recorder.FailWith(nil)
	require.NoError(t, typed.Dispatch(t.Context(), recorder, sendWelcome, welcomeEmail{}))
	queuetest.AssertPushedTimes(t, recorder, sendWelcome, 1)
}

func TestRecorderRejectsWhatARealPublisherRejects(t *testing.T) {
	recorder := queuetest.NewRecorder()
	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	assert.ErrorIs(t, recorder.QueueAt(canceled, rawMessage("x"), time.Now()), context.Canceled)
	assert.ErrorIs(t, recorder.QueueAt(nilContext(), rawMessage("x"), time.Now()), context.Canceled)
	assert.EqualError(t, recorder.Queue(nil), "queuetest: queued message is required")
	assert.ErrorIs(t, recorder.QueueAt(t.Context(), rawMessage("x"), time.Time{}), queue.ErrInvalidDueTime)
	assert.ErrorIs(t, recorder.Queue(rawMessage("x"), job.AllowOption{}.WithRetryCount(-1)), job.ErrInvalidMessage)
	assert.ErrorIs(t, typed.Dispatch(t.Context(), recorder, sendWelcome, welcomeEmail{},
		typed.WithOptions(job.AllowOption{}.WithTimeout(-time.Second))), job.ErrInvalidMessage)
	assert.True(t, queuetest.AssertNothingPushed(t, recorder))
}

func TestRecorderIsSafeForConcurrentDispatch(t *testing.T) {
	recorder := queuetest.NewRecorder()
	var wait sync.WaitGroup
	for index := range 50 {
		wait.Go(func() {
			assert.NoError(t, typed.Dispatch(context.Background(), recorder, issueRefund,
				refund{Order: fmt.Sprint(index)}))
		})
	}
	wait.Wait()

	queuetest.AssertPushedTimes(t, recorder, issueRefund, 50)
}

// Attempt runs the handler with an attempt on its context, as the Queue does,
// and keeps one the caller already set.
func TestAttemptSetsTheHandlerAttempt(t *testing.T) {
	registry := typed.NewRegistry()
	var seen []job.Attempt
	require.NoError(t, typed.Register(registry, issueRefund, func(ctx context.Context, _ refund) error {
		attempt, ok := job.AttemptFromContext(ctx)
		assert.True(t, ok)
		seen = append(seen, attempt)
		return nil
	}))
	queuetest.Attempt(t.Context(), registry, issueRefund, refund{Order: "ok"})
	given := job.Attempt{Delivery: 2, Handler: 3}
	queuetest.Attempt(job.ContextWithAttempt(t.Context(), given), registry, issueRefund, refund{Order: "ok"})
	assert.Equal(t, []job.Attempt{{Handler: 1}, given}, seen)
}

func TestAttemptClassifiesHandlerOutcomes(t *testing.T) {
	registry := typed.NewRegistry()
	require.NoError(t, typed.Register(registry, issueRefund, func(_ context.Context, value refund) error {
		switch value.Order {
		case "ok":
			return nil
		case "busy":
			return errors.New("payment provider busy")
		case "closed":
			return management.NewFailure(management.ClassificationPermanent, "order_closed", errors.New("closed"))
		case "timeout":
			return context.DeadlineExceeded
		default:
			return errors.New("unexpected order")
		}
	}))

	success := queuetest.Attempt(t.Context(), registry, issueRefund, refund{Order: "ok"})
	busy := queuetest.Attempt(t.Context(), registry, issueRefund, refund{Order: "busy"})
	closed := queuetest.Attempt(t.Context(), registry, issueRefund, refund{Order: "closed"})
	timeout := queuetest.Attempt(t.Context(), registry, issueRefund, refund{Order: "timeout"})
	unknown := queuetest.Attempt(t.Context(), registry, sendWelcome, welcomeEmail{})
	noRegistry := queuetest.Attempt(t.Context(), nil, issueRefund, refund{})

	assert.True(t, success.AssertSucceeded(t))
	assert.True(t, busy.AssertRetryable(t))
	assert.True(t, closed.AssertTerminal(t))
	assert.True(t, unknown.AssertTerminal(t))
	assert.ErrorIs(t, unknown.Err, typed.ErrUnknownJob)
	assert.ErrorIs(t, noRegistry.Err, typed.ErrInvalidJob)
	assert.Equal(t, management.ClassificationCanceled, timeout.Classification)
	assert.False(t, timeout.Retryable(), "a canceled attempt is neither retryable nor terminal")
	assert.False(t, timeout.Terminal(), "a canceled attempt is neither retryable nor terminal")

	spy := newSpy(t)
	assert.False(t, success.AssertRetryable(spy))
	assert.False(t, success.AssertTerminal(spy))
	assert.False(t, busy.AssertSucceeded(spy))
	assert.False(t, busy.AssertTerminal(spy))
	assert.False(t, closed.AssertRetryable(spy))
	assert.Equal(t, []string{
		"queuetest: want a retryable failure, got success",
		"queuetest: want a terminal failure, got success",
		"queuetest: want success, got retryable failure: payment provider busy",
		"queuetest: want a terminal failure, got retryable failure: payment provider busy",
		"queuetest: want a retryable failure, got permanent failure: permanent failure: order_closed",
	}, spy.failed())
}

func TestAttemptReportsAnUnencodablePayload(t *testing.T) {
	channels := typed.Define[chan int]("channels")
	registry := typed.NewRegistry()
	require.NoError(t, typed.Register(registry, channels, func(context.Context, chan int) error { return nil }))

	result := queuetest.Attempt(t.Context(), registry, channels, make(chan int))

	require.Error(t, result.Err)
	assert.Equal(t, management.ClassificationRetryable, result.Classification)
}

// TestRecorderAndQueueAreInterchangeablePublishers keeps the recorder a drop-in
// replacement for the queue in application code that takes a publisher.
func TestRecorderAndQueueAreInterchangeablePublishers(t *testing.T) {
	q, err := queue.NewQueue(queue.WithWorker(queue.NewRing()))
	require.NoError(t, err)
	for _, publisher := range []typed.DelayedPublisher{q, queuetest.NewRecorder()} {
		assert.NoError(t, typed.Dispatch(t.Context(), publisher, sendWelcome, welcomeEmail{}))
	}
}

// nilContext returns a nil context, the rejected input under test.
func nilContext() context.Context {
	var ctx context.Context
	return ctx
}
