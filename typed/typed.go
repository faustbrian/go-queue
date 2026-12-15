// Package typed adds an optional typed job layer over the byte-oriented queue.
//
// A Job ties a stable name to a Go payload type. Producers Dispatch a value of
// that type and consumers Register a handler for it; the payload travels as
// JSON inside a small envelope that carries the name. The compiler checks that
// a dispatched value and a registered handler match the job's type, so a
// wrong payload type does not build. The package uses generics, not
// reflection, and keeps no global state: each Registry is explicit and every
// Dispatch names its publisher.
//
// Define jobs once, as package variables, and share the definitions between
// producers and consumers: Define takes the payload type as its type argument
// and the stable job name as its argument. Register a handler for the job on a
// Registry, pass the registry's Handle method as the queue's run function, and
// call Dispatch with the job and a payload. The Example_typedJobs example in
// the root package and the cookbook show the complete flow.
package typed

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	queue "github.com/faustbrian/go-queue/v2"
	"github.com/faustbrian/go-queue/v2/core"
	"github.com/faustbrian/go-queue/v2/internal/jobenvelope"
	"github.com/faustbrian/go-queue/v2/job"
	"github.com/faustbrian/go-queue/v2/management"
)

const (
	// FailureCodeUnknownJob classifies a delivery whose job name has no
	// registered handler. The delivery is malformed, not retryable.
	FailureCodeUnknownJob = "unknown_job"
	// FailureCodeMalformedJob classifies a delivery whose envelope or payload
	// cannot be decoded into the registered job type.
	FailureCodeMalformedJob = "malformed_job"
)

var (
	// ErrInvalidJob reports a job definition, handler or publisher that
	// cannot be used, such as a blank job name or a nil handler.
	ErrInvalidJob = errors.New("typed: invalid job")
	// ErrDuplicateJob reports a second handler for an already registered name.
	ErrDuplicateJob = errors.New("typed: job is already registered")
	// ErrUnknownJob reports a delivery whose job name has no handler.
	ErrUnknownJob = errors.New("typed: unknown job")
	// ErrMalformedJob reports a delivery that is not a decodable typed job.
	ErrMalformedJob = errors.New("typed: malformed job")
)

// Job names a job whose payload has type T. Define it once, as a package
// variable, and use it to Register handlers and Dispatch payloads.
type Job[T any] struct {
	name string
}

// Define returns the job named name with payload type T. The name is the
// stable wire identity: renaming it strands jobs already queued under the old
// name. Register and Dispatch reject a blank or oversized name.
func Define[T any](name string) Job[T] {
	return Job[T]{name: name}
}

// Name returns the job's wire name.
func (j Job[T]) Name() string {
	return j.name
}

func (j Job[T]) validate() error {
	if strings.TrimSpace(j.name) == "" || len(j.name) > job.MaxMetadataValueBytes {
		return fmt.Errorf("%w: job name must be non-blank and at most %d bytes",
			ErrInvalidJob, job.MaxMetadataValueBytes)
	}
	return nil
}

// Registry routes delivered typed jobs to their handlers by job name. Register
// handlers before the queue starts; Handle is safe for concurrent use.
type Registry struct {
	mu       sync.RWMutex
	handlers map[string]func(context.Context, []byte) error
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	return &Registry{handlers: make(map[string]func(context.Context, []byte) error)}
}

// Register makes handle run for every delivered j. It returns ErrInvalidJob
// for a nil registry, an invalid name or a nil handler, and ErrDuplicateJob
// when the name already has a handler.
func Register[T any](registry *Registry, j Job[T], handle func(context.Context, T) error) error {
	if registry == nil {
		return fmt.Errorf("%w: registry is required", ErrInvalidJob)
	}
	if err := j.validate(); err != nil {
		return err
	}
	if handle == nil {
		return fmt.Errorf("%w: handler for job %q is required", ErrInvalidJob, j.name)
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.handlers == nil {
		registry.handlers = make(map[string]func(context.Context, []byte) error)
	}
	if _, exists := registry.handlers[j.name]; exists {
		return fmt.Errorf("%w: %q", ErrDuplicateJob, j.name)
	}
	registry.handlers[j.name] = func(ctx context.Context, payload []byte) error {
		value, err := decodePayload[T](payload)
		if err != nil {
			return malformed(fmt.Errorf("%w: job %q payload: %w", ErrMalformedJob, j.name, err))
		}
		return handle(ctx, value)
	}
	return nil
}

// Handle decodes one delivery and runs the handler registered for its job
// name. Its signature matches the queue's run function, so pass
// registry.Handle to queue.WithFn or a backend's WithRunFunc. A delivery that
// is not a typed job, or whose payload does not decode, returns a malformed
// management.Failure with FailureCodeMalformedJob; an unregistered name
// returns one with FailureCodeUnknownJob. Handler errors are returned
// unchanged, so their own classification decides retries.
//
// An unknown job is dead-lettered on its first delivery, so deploy consumers
// that register a job before producers start dispatching it.
func (r *Registry) Handle(ctx context.Context, task core.TaskMessage) error {
	if task == nil {
		return malformed(fmt.Errorf("%w: delivery is missing", ErrMalformedJob))
	}
	envelope, err := jobenvelope.Decode(task.Payload())
	if err != nil {
		return malformed(fmt.Errorf("%w: %w", ErrMalformedJob, err))
	}
	r.mu.RLock()
	handler, ok := r.handlers[envelope.Job]
	r.mu.RUnlock()
	if !ok {
		return management.NewFailure(
			management.ClassificationMalformed,
			FailureCodeUnknownJob,
			fmt.Errorf("%w: %q", ErrUnknownJob, envelope.Job),
		)
	}
	return handler(ctx, envelope.Payload)
}

func malformed(cause error) error {
	return management.NewFailure(management.ClassificationMalformed, FailureCodeMalformedJob, cause)
}

// Publisher admits encoded jobs. queue.Queue and the Valkey Streams Publisher
// implement it.
type Publisher interface {
	// Queue admits message for immediate delivery with the first option.
	Queue(message core.QueuedMessage, opts ...job.AllowOption) error
}

// DelayedPublisher admits encoded jobs for delivery no earlier than a due
// time. queue.Queue implements it and returns queue.ErrUnsupported when its
// worker cannot delay work; the Valkey Streams Publisher implements it too.
type DelayedPublisher interface {
	Publisher
	// QueueAt admits message for delivery no earlier than at. ctx bounds the
	// admission only.
	QueueAt(ctx context.Context, message core.QueuedMessage, at time.Time, opts ...job.AllowOption) error
}

// DispatchOption configures one Dispatch call.
type DispatchOption func(*dispatchConfig)

type dispatchConfig struct {
	options job.AllowOption
	delay   time.Duration
	at      time.Time
	delayed bool
}

// WithDelay delivers the job no earlier than delay after Dispatch is called.
// A delay of zero or less dispatches immediately.
func WithDelay(delay time.Duration) DispatchOption {
	return func(config *dispatchConfig) {
		config.delay = delay
		config.at = time.Time{}
		config.delayed = delay > 0
	}
}

// DelayUntil delivers the job no earlier than at. A zero at makes Dispatch
// return queue.ErrInvalidDueTime; a past at is due immediately.
func DelayUntil(at time.Time) DispatchOption {
	return func(config *dispatchConfig) {
		config.delay = 0
		config.at = at
		config.delayed = true
	}
}

// WithOptions applies per-message execution options such as retries and
// timeout. Build them with the job.AllowOption value methods.
func WithOptions(options job.AllowOption) DispatchOption {
	return func(config *dispatchConfig) {
		config.options = options
	}
}

// Dispatch encodes payload as j and admits it through publisher. Without a
// delay it calls publisher.Queue. With WithDelay or DelayUntil it requires a
// DelayedPublisher and returns queue.ErrUnsupported otherwise. The job name
// becomes the message's metadata JobType unless the options already set one.
// ctx is checked before admission and bounds delayed admission; immediate
// admission follows the publisher's own bound. Success is admission, not
// handling.
func Dispatch[T any](
	ctx context.Context, publisher Publisher, j Job[T], payload T, opts ...DispatchOption,
) error {
	if ctx == nil {
		return context.Canceled
	}
	if publisher == nil {
		return fmt.Errorf("%w: publisher is required", ErrInvalidJob)
	}
	if err := j.validate(); err != nil {
		return err
	}
	config := dispatchConfig{}
	for _, opt := range opts {
		if opt != nil {
			opt(&config)
		}
	}
	body, err := jobenvelope.Encode(j.name, payload)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	options := withJobType(config.options, j.name)
	message := envelopeMessage(body)
	if !config.delayed {
		return publisher.Queue(message, options)
	}
	delayed, ok := publisher.(DelayedPublisher)
	if !ok {
		return queue.ErrUnsupported
	}
	at := config.at
	if config.delay > 0 {
		at = time.Now().Add(config.delay)
	}
	if at.IsZero() {
		return queue.ErrInvalidDueTime
	}
	return delayed.QueueAt(ctx, message, at, options)
}

func withJobType(options job.AllowOption, name string) job.AllowOption {
	var metadata job.Metadata
	if options.Metadata != nil {
		metadata = *options.Metadata
	}
	if metadata.JobType == "" {
		metadata.JobType = name
	}
	return options.WithMetadata(metadata)
}

func decodePayload[T any](payload []byte) (T, error) {
	var value T
	err := jobenvelope.DecodePayload(payload, &value)
	return value, err
}

// envelopeMessage is an encoded typed job admitted as a queue message.
type envelopeMessage []byte

// Bytes returns the encoded envelope.
func (m envelopeMessage) Bytes() []byte { return m }
