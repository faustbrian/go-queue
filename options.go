package queue

import (
	"context"
	"runtime"
	"time"

	"github.com/faustbrian/go-queue/v2/core"
	"github.com/faustbrian/go-queue/v2/management"
)

var (
	defaultCapacity  = 10_000
	defaultNewLogger = NewLogger()
	defaultFn        = func(context.Context, core.TaskMessage) error { return nil }
)

// defaultWorkerCount returns the worker count used when none is configured:
// runtime.GOMAXPROCS(0), read when the options are built. Unlike
// runtime.NumCPU, it follows a container's CPU limit.
func defaultWorkerCount() int64 {
	return int64(runtime.GOMAXPROCS(0))
}

// Option is a functional option for configuring a Queue.
// It follows the functional options pattern for flexible and extensible configuration.
type Option interface {
	apply(*Options)
}

// OptionFunc is a function adapter that implements the Option interface.
// It allows regular functions to be used as Options.
type OptionFunc func(*Options)

// apply implements the Option interface by calling the function with the provided options.
func (f OptionFunc) apply(option *Options) {
	if f == nil {
		return
	}
	f(option)
}

// WithWorkerCount sets the number of concurrent worker goroutines that will process jobs.
// If num is less than or equal to 0, it defaults to runtime.GOMAXPROCS(0).
// More workers allow higher concurrency but consume more system resources.
//
// Example:
//
//	q := NewPool(10, WithWorkerCount(4)) // Creates a pool with 4 workers
func WithWorkerCount(num int64) Option {
	return OptionFunc(func(q *Options) {
		if num <= 0 {
			num = defaultWorkerCount()
		}
		q.workerCount = num
	})
}

// WithQueueSize sets the maximum capacity of the queue.
// The Ring defaults to 10,000 pending jobs; zero explicitly makes it unbounded.
// This does not configure capacity for external workers or count running jobs.
// When set to a positive value, Queue() will return ErrMaxCapacity when the limit is reached.
// Use this to prevent memory exhaustion under high load.
//
// Example:
//
//	q := NewPool(5, WithQueueSize(1000)) // Queue will hold at most 1000 pending tasks
func WithQueueSize(num int) Option {
	return OptionFunc(func(q *Options) {
		q.queueSize = num
	})
}

// WithLogger sets a custom logger for queue events and errors.
// By default, the queue uses a standard logger that writes to stderr.
// Use NewEmptyLogger() to disable logging entirely.
//
// Example:
//
//	q := NewPool(5, WithLogger(myCustomLogger))
//	// or disable logging:
//	q := NewPool(5, WithLogger(NewEmptyLogger()))
func WithLogger(l Logger) Option {
	return OptionFunc(func(q *Options) {
		q.logger = l
	})
}

// WithMetric sets a custom metrics collector for tracking queue statistics.
// The default metric tracks busy workers, success/failure counts, and submitted tasks.
// Implement the Metric interface to integrate with custom monitoring systems.
//
// Example:
//
//	q := NewPool(5, WithMetric(myPrometheusMetric))
func WithMetric(m Metric) Option {
	return OptionFunc(func(q *Options) {
		q.metric = m
	})
}

// WithObserver installs a lifecycle observer for queue events.
func WithObserver(observer Observer) Option {
	return OptionFunc(func(q *Options) {
		q.observer = observer
	})
}

// WithWorker sets a custom worker implementation for the queue backend.
// By default, NewPool uses an in-memory Ring buffer worker.
// Use this to integrate external queue systems like NSQ, NATS, Redis, or RabbitMQ.
// This option is required when using NewQueue() instead of NewPool().
//
// Example:
//
//	q, _ := NewQueue(WithWorker(myNSQWorker), WithWorkerCount(10))
func WithWorker(w core.Worker) Option {
	return OptionFunc(func(q *Options) {
		q.worker = w
	})
}

// WithWorkerLifecycle enables queue-owned management admission, drain, status,
// desired-state, and lifecycle command handling.
func WithWorkerLifecycle(lifecycle *management.WorkerLifecycle) Option {
	return OptionFunc(func(q *Options) {
		q.lifecycleConfigured = true
		q.lifecycle = lifecycle
	})
}

// WithFn sets a custom handler function that will be called to process tasks.
// It configures Ring.Run; custom/network workers own their own handler options.
// The context allows cancellation and timeout control during task execution.
// If not set, defaults to a no-op function that returns nil.
//
// Example:
//
//	handler := func(ctx context.Context, msg core.TaskMessage) error {
//	    // Process the message
//	    return processTask(msg)
//	}
//	q := NewPool(5, WithFn(handler))
func WithFn(fn func(context.Context, core.TaskMessage) error) Option {
	return OptionFunc(func(q *Options) {
		q.fn = fn
	})
}

// WithAfterFn sets a callback function that will be executed after each job completes.
// This callback runs regardless of whether the job succeeded or failed.
// It runs synchronously after metrics/observation. Scheduling is already
// released, so another task can start first. Calls may overlap, and a blocking
// callback delays its work wrapper; panics are contained by Root Queue.
// Useful for cleanup, logging, or triggering post-processing workflows.
//
// Example:
//
//	q := NewPool(5, WithAfterFn(func() {
//	    log.Println("Job completed")
//	}))
func WithAfterFn(afterFn func()) Option {
	return OptionFunc(func(q *Options) {
		q.afterFn = afterFn
	})
}

// WithRetryInterval sets the interval at which the queue polls for new tasks when the queue is empty.
// This delays polling after Request errors, including but not limited to empty
// intake. Notifications/admission closure can wake the wait earlier.
// Lower values provide faster response to new tasks but increase CPU usage.
// Defaults to 1 second.
//
// Example:
//
//	q := NewPool(5, WithRetryInterval(100*time.Millisecond)) // Poll every 100ms
func WithRetryInterval(d time.Duration) Option {
	return OptionFunc(func(q *Options) {
		q.retryInterval = d
	})
}

// Options holds the configuration parameters for a Queue.
// Use the With* functions to configure these options when creating a queue.
type Options struct {
	workerCount         int64                                         // Number of concurrent worker goroutines
	logger              Logger                                        // Logger for queue events
	queueSize           int                                           // Maximum queue capacity, 0 means unlimited
	worker              core.Worker                                   // Worker implementation for queue backend
	fn                  func(context.Context, core.TaskMessage) error // Task handler function
	afterFn             func()                                        // Callback executed after each job
	metric              Metric                                        // Metrics collector
	observer            Observer                                      // Lifecycle event observer
	retryInterval       time.Duration                                 // Polling interval when queue is empty
	lifecycleConfigured bool
	lifecycle           *management.WorkerLifecycle
}

// NewOptions creates an Options struct with default values and applies any provided options.
// Default values:
//   - workerCount: runtime.GOMAXPROCS(0)
//   - queueSize: 10,000 pending Ring jobs (zero explicitly disables the bound)
//   - logger: stderr logger with timestamps
//   - worker: nil (must be provided via WithWorker or use NewPool which sets Ring)
//   - fn: no-op function returning nil
//   - metric: built-in metric tracker
//   - retryInterval: 1 second
func NewOptions(opts ...Option) *Options {
	o := &Options{
		workerCount:   defaultWorkerCount(),
		queueSize:     defaultCapacity,
		logger:        defaultNewLogger,
		worker:        nil,
		fn:            defaultFn,
		metric:        NewMetric(),
		observer:      emptyObserver{},
		retryInterval: time.Second,
	}

	// Apply each provided option to override defaults
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt.apply(o)
	}
	if o.logger == nil {
		o.logger = defaultNewLogger
	}
	if o.metric == nil {
		o.metric = NewMetric()
	}
	if o.observer == nil {
		o.observer = emptyObserver{}
	}
	if o.fn == nil {
		o.fn = defaultFn
	}

	return o
}
