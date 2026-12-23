# Public API reference

[Documentation index](README.md)

Go package documentation remains authoritative for exact signatures. This page
maps the stable concepts new adopters need.

## Root package

- `NewQueue(options...) (*Queue, error)` creates a coordinator around a worker.
- `NewPool(size, options...) *Queue` creates an in-memory queue.
- `NewRing(options...) *Ring` creates an in-memory worker.
- `Queue.Start`, `Shutdown`, `Release`, and `Wait` control the compatibility
  lifecycle. `CloseAdmission` is the prompt split phase that rejects new
  submissions and stops backend intake without releasing the worker.
  `ReleaseContext` and `WaitContext` add service-owned bounds;
  `ReleaseContext` drains admitted work before transport release.
- `ErrWorkerShutdownPanic` classifies a contained concrete worker shutdown
  panic without retaining or formatting its value.
- `Queue.Queue` submits byte-backed messages; `Queue.QueueTask` submits local
  functions.
- `Queue.QueueAt(ctx, message, at, options...)` admits a message for delivery
  no earlier than `at` when the worker implements `core.DelayedWorker` (Redis
  Streams and Valkey Streams). Other workers return `ErrUnsupported`, which
  also matches `errors.ErrUnsupported`. A zero `at` returns
  `ErrInvalidDueTime`; a past `at` is due immediately. A full delay store
  returns `ErrDelayStoreFull`, which also matches `ErrMaxCapacity`.
- `WithWorkerCount`, `WithQueueSize`, `WithRetryInterval`, `WithLogger`,
  `WithMetric`, `WithObserver`, and `WithAfterFn` configure coordination.
- `Metric` exposes busy, submitted, success, failure, and completed counters.
- `Observer` receives `Event` values for lifecycle transitions.
- Failure events include only package-owned `Classification` and `FailureCode`
  dimensions suitable for bounded aggregation; `Err` remains for protected
  diagnostic handling and must not be used as a metric label.
- `core.WorkerMetadata` lets workers add backend and queue identity to every
  lifecycle event.
- `core.DeliveryValidator` lets a worker validate each decoded task once before
  handler timeout and retry execution. Validation errors use normal classified
  backend settlement.
- `core.DelayedWorker` lets a worker hold a task in a delay store until a due
  time. Success is admission to the delay store, not delivery.

## Job package

- `job.Message` is the wire envelope.
- `job.AllowOption` configures retries, backoff, jitter, timeout, and optional
  operational metadata.
- `job.Metadata` carries optional original job identity, payload schema and
  content type, enqueue time, retry-policy identity, handler and job type,
  tags, trace, tenant, producer version, and a bounded transport-neutral
  correlation carrier plus a separately bounded trace-context carrier. Unknown
  fields remain empty. `TraceID` is an operational identity field and is not a
  replacement for the W3C trace carrier.
- `Message.CorrelationMetadata` returns a copy of that carrier so delivery
  middleware cannot mutate the wire envelope.
- `Message.TraceContextMetadata` returns the same isolation for caller-owned
  OpenTelemetry propagation metadata.
- Metadata identities and tag keys/values are limited to 256 bytes, and each
  message is limited to 32 tags. Correlation is limited to three fields.
  Trace-context carriers are limited to 16 fields, 64-byte field names, and
  eight kibibytes total. Constructors clone metadata so later caller mutation
  cannot change the queued envelope.
- `Metadata.Validate` lets adapters reject untrusted metadata before storing or
  exposing it.
- `AllowOption` value methods `WithRetryCount`, `WithRetryDelay`,
  `WithRetryFactor`, `WithRetryMin`, `WithRetryMax`, `WithJitter`,
  `WithTimeout`, and `WithMetadata` return a copy with one field set, so
  options chain as `job.AllowOption{}.WithRetryCount(3).WithTimeout(time.Minute)`.
- `job.Int64`, `Float64`, `Time`, and `Bool` build pointer options. They are
  deprecated in favor of the value methods and are removed in v3.
- `job.DecodeE(data, maxBytes)` returns classifiable decode, size, and metadata
  errors. `Decode` remains a legacy panic wrapper.
- `job.DefaultMaxMessageBytes` is one mebibyte and `job.MaxRetryCount` is 100.
- `Message.Validate` checks execution metadata before enqueue or delivery.
- `Message.SetAcknowledgement` is intended for backend implementers.
- `job.AttemptFromContext` returns the `job.Attempt` the Queue sets on every
  handler and Task context: `Delivery`, the backend's 1-based delivery count,
  and `Handler`, the 1-based execution within that delivery. Valkey Streams
  and NSQ record the delivery count with `Message.SetDeliveryAttempt` before
  validation, the attempt-limit resolver and the handler run; other backends
  leave it zero. `job.ContextWithAttempt` sets one for custom runners, and
  `queuetest.Attempt` sets `Handler: 1` when the context carries none.

## Typed jobs

Package `typed` is an optional layer over byte payloads. It uses generics, not
reflection, and keeps no global registry.

- `typed.Define[T](name) Job[T]` names a job whose payload has type `T`.
  Define it once and share it between producers and consumers.
- `typed.Register(registry, job, handle)` adds a `func(context.Context, T)
  error` handler to an explicit `*typed.Registry`. Blank names and nil handlers
  return `ErrInvalidJob`; a second handler for a name returns `ErrDuplicateJob`.
- `Registry.Handle` has the run-function signature, so pass it to
  `queue.WithFn` or a backend's `WithRunFunc`. An unregistered name fails as a
  malformed `management.Failure` with code `unknown_job` and is dead-lettered
  on first delivery, so register a job in consumers before producers dispatch
  it; an undecodable
  envelope or payload fails as malformed with code `malformed_job`. Handler
  errors pass through unchanged.
- `typed.Dispatch(ctx, publisher, job, payload, options...)` encodes the payload
  as JSON inside a `{"v":1,"job":…,"payload":…}` envelope and sets the message's
  metadata `JobType` to the job name unless the options set one. A payload or
  handler of the wrong type does not compile.
- `typed.WithDelay` and `typed.DelayUntil` require a `typed.DelayedPublisher`
  and return `queue.ErrUnsupported` otherwise. `typed.WithOptions` passes job
  options such as retries and timeout.
- `typed.Publisher` is satisfied by `*queue.Queue` and the Valkey Streams
  `*valkeystream.Publisher`; both also satisfy `typed.DelayedPublisher`.

## Testing helpers

Package `queuetest` replaces generated mocks for code that dispatches typed jobs.

- `queuetest.NewRecorder()` returns an in-memory `typed.DelayedPublisher` that
  records each admitted message, its options, and its due time. `FailWith`
  makes admission fail; `Reset` forgets recorded messages.
- `AssertPushed`, `AssertPushedTimes`, `AssertNotPushed`, and
  `AssertNothingPushed` check recorded jobs, optionally filtered by payload
  match functions. `PushedJobs` returns the decoded payloads.
- `queuetest.Attempt(ctx, registry, job, payload)` runs one delivery through a
  registry. Its result reports `Retryable` or `Terminal` and offers
  `AssertSucceeded`, `AssertRetryable`, and `AssertTerminal`.

## Backend constructors

Every backend provides `NewWorkerE(options...) (*Worker, error)` for production
startup and a compatibility `NewWorker(options...) *Worker` wrapper. New code
should use the error-returning form.

Backend-specific options are documented in [backend setup guides](backends/redis.md)
and in Go doc comments beside each option.

All network backends provide `WithRequestTimeout`. Redis Pub/Sub and Redis
Streams provide `WithConnectTimeout`; NATS and NSQ provide the same startup
bound. The nested RabbitMQ adapter requires `WithNativeConfig`, whose
connection policy owns endpoints, verified TLS, credentials, dial/heartbeat,
and bounded runtime recovery. NSQ also provides
`WithTouchInterval`, `WithDeadLetter`, and `DecodeDeadLetter` for converting a
terminal envelope into a hidden-by-default `management.JobRecord`. RabbitMQ
provides `WithPublishTimeout`, `DeadLetterConfig`, and `WithDeadLetter` for
mandatory confirmed publish and terminal policy. `WithReconnectConfig` remains
only for source compatibility and does not override native recovery.

Redis Streams exposes `Worker.Stats(context.Context)`. Its result reports
consumer-group `Depth`, `Pending`, `Lag`, whether lag is known,
`OldestJobAge`, `DelayedDepth`, the jobs waiting in the delay store, and
`DelayedMoved`, the delayed jobs this Worker has moved to the stream since it started; it may undercount after an ambiguous move error, so sum it across workers for a fleet view. `Depth` is `-1` when Redis reports
indeterminate lag.
`WithRecordRetention` deliberately enables exact maximum-count retention for
failure and dead-letter streams; it is independent of source `WithMaxLength`.
A positive source `WithMaxLength` is a hard direct-enqueue capacity and never
uses destructive source trimming.

Valkey Streams provides a package-owned API in `valkeystream`: `NewWorkerE`,
`NewWorker`, `Worker`, `NewPublisherE`, `Publisher`, `Option`,
`ConfigurationError`, and `Stats`. `Publisher.Queue` accepts the same queued
message and job-option contract as the root queue, but never creates a consumer
group or starts read and reclaim loops. `Publisher.QueueAt` and
`Worker.QueueAt` hold a job in the stream's delay store until its due time. Connection options cover address, ACL
authentication, database, cloned TLS configuration, client identity,
dial/command/request/block/shutdown timeouts, and the bounded blocking pool.
Queue options cover stream, group, consumer, hard source admission capacity,
exact record retention, read batch, reclaim policy, dead-letter policy,
explicit canceled failure codes that become terminal only after attempt
exhaustion, logger, and handler. Infrastructure failures and unlisted
cancellations remain pending. `WithUndecodableObserver` observes each failed
decode of a delivered entry, which no validator or handler sees; an entry
whose dead-lettering failed is observed again on each redelivery.
`WithoutDelayedStore` turns off the delay store, so a Worker touches only its
stream keys and `QueueAt` returns `queue.ErrUnsupported`.
No `valkey-go` request, response, option, error, or connection type appears in
these signatures.

## Service lifecycle adapter

- `queueservice.NewProducer` retains an explicit concrete producer and accepts
  caller-owned publish and optional shutdown callbacks.
- `Producer.Publish` requires correlation values in its context, creates a
  child message hop through `correlation/queue`, and preserves other job
  options without mutating caller metadata. Its concrete publish callback
  receives the child correlation in context. `TracePropagator`, when
  configured, injects caller-owned OpenTelemetry context into a separate
  bounded carrier.
- `Producer.Component` rejects new publishes during service stop, waits for
  accepted calls, and only then invokes an owned transport shutdown.
- `queueservice.NewHandler` wraps the application handler at backend
  construction time. Every delivery receives a new request ID; inbound
  workflow and causation survive only when `TrustedMetadata` is explicit.
  `TracePropagator` independently extracts W3C context before application code.
- `queueservice.NewWorker` exposes the exact `*queue.Queue`; its component
  starts the coordinator and uses `ReleaseContext` during service shutdown.

`valkeystream.Worker.Stats(context.Context)` reports `Depth`, `Pending`, `Lag`,
`LagKnown`, `OldestPendingAge`, `DelayedDepth`, and monotonic local
`Enqueued`, `Delivered`, `Reclaimed`, `Retries`, `Acknowledged`,
`DeadLettered`, `SettlementFailures`, and `DelayedMoved` counters. See the [complete Valkey guide](backends/valkey-streams.md).

## Management package

- `management.NewFailure` preserves its cause for `errors.Is` and `errors.As`,
  but its `Error` string contains only the stable classification and safe code.
- `management.ResolveFailure` selects both classification and code across
  wrapped or joined errors. Safety precedence is infrastructure, canceled,
  malformed, permanent, then retryable; equal-rank codes use lexical order.
- `management.ProtocolVersion` and `management.ProtocolRange` define the
  rolling-upgrade compatibility window.
- `management.Capability` constants identify optional visibility and control
  operations without exposing a backend client.
- `CapabilityRetentionCount`, `CapabilityRetentionTime`, and
  `CapabilityRetentionBytes` report independently negotiable retention modes.
  Manual purge continues to use `CapabilityPurge`; absence means unsupported.
- `management.Negotiate` classifies older, newer, missing, and compatible
  workers and enables only capabilities both peers report.
- `management.Compatibility` preserves worker-only and control-plane-only
  capabilities for truthful diagnostic presentation.
- `management.WorkerStatus` reports bounded identity, version, lifecycle,
  queue, concurrency, drain, backend, protocol, and capability fields.
- `management.QueueStatus` exposes point-in-time queue metrics through
  `management.Measurement`, whose `Supported` field distinguishes an honest
  zero from an unavailable backend measurement. Supported gauges and rates
  are validated as finite, non-negative observations.
- `management.Command` validates protocol, actor, reason, idempotency,
  deadline, action/target compatibility, purge confirmation, and replay
  safeguards before an adapter may enforce it.
- `management.CommandResult` exposes acknowledged, rejected, failed,
  unsupported, timed-out, partial, and unknown outcomes through stable
  redacted failure codes.
- `management.Controller` is the backend-neutral interface implemented by
  `queue` adapters; control planes must not bypass it with native clients.
- `management.DesiredStateReconciler` applies authoritative queue, worker, and
  worker-group lifecycle revisions monotonically without owning a scheduler.
- `management.NewWorkerLifecycle` creates bounded queue admission and
  in-flight accounting for pause, resume, drain, and terminate enforcement.
- `queue.WithWorkerLifecycle` binds that lifecycle to a `Queue`. The worker
  must implement `management.StatusProvider`; the resulting queue implements
  `management.Controller`, `management.DesiredStateApplier`, and
  `management.StatusProvider`.
- `management.RecordReader` lists and inspects failures and dead letters using
  validated bounded pages, cursors, searches, sorts, and payload visibility.
- `management.Payload` defaults to hidden; redacted and privileged revealed
  forms reject unexpected or oversized data.
- `managementhttp.NewHandler` and `managementhttp.NewClient` provide a bounded,
  bearer-authenticated remote `management.StatusReader`,
  `management.RecordReader`, and `management.Controller` with an explicit
  snake-case wire contract.
- `managementhttp.NewFleetClient` implements the same contracts across at most
  100 dynamically resolved worker endpoints. It aggregates status, routes
  worker commands to the endpoint reporting that worker, fans queue and
  worker-group commands across the fleet, and returns explicit partial or
  unavailable outcomes when acknowledgements are incomplete.

See the [management protocol guide](management.md) for upgrade and failure
semantics.
