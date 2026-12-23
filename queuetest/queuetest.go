// Package queuetest provides test doubles and assertions for code that
// dispatches typed jobs, without generated mocks or a running backend.
//
// A Recorder stands in for the publisher, so a test can assert what was
// pushed:
//
//	recorder := queuetest.NewRecorder()
//	signup := NewSignupService(recorder) // takes a typed.Publisher
//	require.NoError(t, signup.Register(ctx, "a@example.com"))
//	queuetest.AssertPushed(t, recorder, SendWelcome, func(email WelcomeEmail) bool {
//		return email.Address == "a@example.com"
//	})
//
// Attempt runs one delivery through a registry the way a worker would, so a
// test can check whether a handler failure is retried or terminal.
package queuetest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	queue "github.com/faustbrian/go-queue/v2"
	"github.com/faustbrian/go-queue/v2/core"
	"github.com/faustbrian/go-queue/v2/internal/jobenvelope"
	"github.com/faustbrian/go-queue/v2/job"
	"github.com/faustbrian/go-queue/v2/management"
	"github.com/faustbrian/go-queue/v2/typed"
)

var _ typed.DelayedPublisher = (*Recorder)(nil)

// Pushed is one message a Recorder admitted.
type Pushed struct {
	// Job is the typed job name, or empty for a message that is not a typed job.
	Job string
	// Body is a copy of the admitted message bytes.
	Body []byte
	// Options is the first job option passed with the message, if any.
	Options job.AllowOption
	// At is the requested due time, or zero for immediate dispatch.
	At time.Time
}

// Recorder is an in-memory typed.DelayedPublisher that records every admitted
// message instead of delivering it. It rejects what a real publisher rejects:
// invalid job options, a nil message and, for QueueAt, a zero due time. It is
// safe for concurrent use.
type Recorder struct {
	mu     sync.Mutex
	pushed []Pushed
	err    error
}

// NewRecorder returns an empty recorder.
func NewRecorder() *Recorder {
	return &Recorder{}
}

// Queue records message for immediate delivery.
func (r *Recorder) Queue(message core.QueuedMessage, opts ...job.AllowOption) error {
	return r.record(message, time.Time{}, opts)
}

// QueueAt records message for delivery at at. It honors a canceled ctx like a
// backend admission would.
func (r *Recorder) QueueAt(
	ctx context.Context, message core.QueuedMessage, at time.Time, opts ...job.AllowOption,
) error {
	if ctx == nil {
		return context.Canceled
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if at.IsZero() {
		return queue.ErrInvalidDueTime
	}
	return r.record(message, at, opts)
}

func (r *Recorder) record(message core.QueuedMessage, at time.Time, opts []job.AllowOption) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return r.err
	}
	if message == nil {
		return errors.New("queuetest: queued message is required")
	}
	// Reject what a real publisher rejects, such as invalid retry options.
	queued := job.NewMessage(message, opts...)
	if err := queued.Validate(); err != nil {
		return err
	}
	body := append([]byte(nil), message.Bytes()...)
	pushed := Pushed{Body: body, At: at}
	if envelope, err := jobenvelope.Decode(body); err == nil {
		pushed.Job = envelope.Job
	}
	if len(opts) > 0 {
		pushed.Options = opts[0]
	}
	r.pushed = append(r.pushed, pushed)
	return nil
}

// FailWith makes every later Queue and QueueAt return err without recording,
// to test how a caller handles a rejected admission. A nil err restores
// recording.
func (r *Recorder) FailWith(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.err = err
}

// Pushed returns a copy of every recorded message in admission order.
func (r *Recorder) Pushed() []Pushed {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Pushed(nil), r.pushed...)
}

// Reset forgets every recorded message.
func (r *Recorder) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pushed = nil
}

// PushedJobs decodes every recorded payload of j, in admission order, along
// with its record. A payload that does not decode as T fails t.
func PushedJobs[T any](t testing.TB, r *Recorder, j typed.Job[T]) ([]T, []Pushed) {
	t.Helper()
	var values []T
	var records []Pushed
	for _, pushed := range r.Pushed() {
		if pushed.Job != j.Name() {
			continue
		}
		envelope, err := jobenvelope.Decode(pushed.Body)
		if err != nil {
			t.Errorf("queuetest: decode pushed job %q: %v", j.Name(), err)
			continue
		}
		var value T
		if err := jobenvelope.DecodePayload(envelope.Payload, &value); err != nil {
			t.Errorf("queuetest: decode pushed job %q payload: %v", j.Name(), err)
			continue
		}
		values = append(values, value)
		records = append(records, pushed)
	}
	return values, records
}

// AssertPushed reports whether at least one j was pushed whose payload
// satisfies every match function, and fails t otherwise.
func AssertPushed[T any](t testing.TB, r *Recorder, j typed.Job[T], match ...func(T) bool) bool {
	t.Helper()
	values, _ := PushedJobs(t, r, j)
	for _, value := range values {
		if matchesAll(value, match) {
			return true
		}
	}
	if len(match) == 0 {
		t.Errorf("queuetest: job %q was not pushed; pushed %v", j.Name(), jobNames(r))
	} else {
		t.Errorf("queuetest: job %q was pushed %d times but no payload matched", j.Name(), len(values))
	}
	return false
}

// AssertPushedTimes reports whether exactly times j were pushed whose payload
// satisfies every match function, and fails t otherwise.
func AssertPushedTimes[T any](
	t testing.TB, r *Recorder, j typed.Job[T], times int, match ...func(T) bool,
) bool {
	t.Helper()
	values, _ := PushedJobs(t, r, j)
	count := 0
	for _, value := range values {
		if matchesAll(value, match) {
			count++
		}
	}
	if count != times {
		t.Errorf("queuetest: job %q was pushed %d times, want %d", j.Name(), count, times)
		return false
	}
	return true
}

// AssertNotPushed reports whether no j was pushed whose payload satisfies
// every match function, and fails t otherwise.
func AssertNotPushed[T any](t testing.TB, r *Recorder, j typed.Job[T], match ...func(T) bool) bool {
	t.Helper()
	return AssertPushedTimes(t, r, j, 0, match...)
}

// AssertNothingPushed reports whether the recorder admitted no message at
// all, typed or not, and fails t otherwise.
func AssertNothingPushed(t testing.TB, r *Recorder) bool {
	t.Helper()
	if pushed := r.Pushed(); len(pushed) != 0 {
		t.Errorf("queuetest: want nothing pushed, got %d messages %v", len(pushed), jobNames(r))
		return false
	}
	return true
}

func matchesAll[T any](value T, match []func(T) bool) bool {
	for _, accept := range match {
		if accept != nil && !accept(value) {
			return false
		}
	}
	return true
}

func jobNames(r *Recorder) []string {
	pushed := r.Pushed()
	names := make([]string, 0, len(pushed))
	for _, message := range pushed {
		name := message.Job
		if name == "" {
			name = "(untyped)"
		}
		names = append(names, name)
	}
	return names
}

// AttemptResult is the outcome of one Attempt.
type AttemptResult struct {
	// Err is the error the registry returned, or nil on success.
	Err error
	// Classification is how the queue would settle Err; it is retryable for nil.
	Classification management.Classification
}

// Attempt encodes payload as j and runs it once through registry.Handle, as a
// worker would deliver it. Use the result to check whether a failure is
// retried or terminal.
func Attempt[T any](ctx context.Context, registry *typed.Registry, j typed.Job[T], payload T) AttemptResult {
	if registry == nil {
		err := fmt.Errorf("%w: registry is required", typed.ErrInvalidJob)
		return AttemptResult{Err: err, Classification: management.ClassifyFailure(err)}
	}
	body, err := jobenvelope.Encode(j.Name(), payload)
	if err != nil {
		return AttemptResult{Err: err, Classification: management.ClassifyFailure(err)}
	}
	message := job.NewMessage(rawMessage(body))
	if _, ok := job.AttemptFromContext(ctx); !ok {
		ctx = job.ContextWithAttempt(ctx, job.Attempt{Handler: 1})
	}
	err = registry.Handle(ctx, &message)
	return AttemptResult{Err: err, Classification: management.ClassifyFailure(err)}
}

// Retryable reports whether the attempt failed and the queue would retry it.
func (a AttemptResult) Retryable() bool {
	return a.Err != nil && a.Classification == management.ClassificationRetryable
}

// Terminal reports whether the attempt failed in a way the queue settles
// without another handler attempt: a permanent or malformed failure.
func (a AttemptResult) Terminal() bool {
	return a.Err != nil && (a.Classification == management.ClassificationPermanent ||
		a.Classification == management.ClassificationMalformed)
}

// AssertSucceeded reports whether the attempt returned no error, and fails t otherwise.
func (a AttemptResult) AssertSucceeded(t testing.TB) bool {
	t.Helper()
	if a.Err != nil {
		t.Errorf("queuetest: want success, got %s failure: %v", a.Classification, a.Err)
		return false
	}
	return true
}

// AssertRetryable reports whether the attempt failed retryably, and fails t otherwise.
func (a AttemptResult) AssertRetryable(t testing.TB) bool {
	t.Helper()
	if !a.Retryable() {
		t.Errorf("queuetest: want a retryable failure, got %s", a.describe())
		return false
	}
	return true
}

// AssertTerminal reports whether the attempt failed terminally, and fails t otherwise.
func (a AttemptResult) AssertTerminal(t testing.TB) bool {
	t.Helper()
	if !a.Terminal() {
		t.Errorf("queuetest: want a terminal failure, got %s", a.describe())
		return false
	}
	return true
}

func (a AttemptResult) describe() string {
	if a.Err == nil {
		return "success"
	}
	return string(a.Classification) + " failure: " + a.Err.Error()
}

type rawMessage []byte

func (m rawMessage) Bytes() []byte { return m }
