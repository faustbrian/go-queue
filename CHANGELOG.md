# Changelog

All notable changes are documented here. The project follows semantic
versioning and Keep a Changelog structure.

## 2.8.0 - 2026-12-29

### Added

- `batch.Poll` lists work immediately and handles one batch with a bounded
  number of workers. It waits for the handlers to finish before starting
  the next delay. Cancellation stops pending dispatch and waits for active
  handlers. The caller still owns claims, retries and acknowledgement.
  Existing workers and queue backends need no changes.

## 2.7.0 - 2026-12-23

### Added

- `valkeystream.WithoutDelayedStore` turns off a stream's delay store for
  deployments that never schedule delayed jobs. A Worker then starts no
  delayed-job mover and reads no delayed depth, so it touches no delay store
  key, and `QueueAt` returns `queue.ErrUnsupported`. Every producer and
  worker of the stream must use it. Since v2.2.0 every
  Worker moved due delayed jobs from `{stream}:delayed` each second, which an
  access rule granting only a stream-name prefix refuses.

## 2.6.0 - 2026-12-23

### Added

- `valkeystream.WithUndecodableObserver` calls an observer once for each
  failed decode of a delivered stream entry, after the Worker tried to
  dead-letter it, with the entry ID, the `malformed_delivery` or
  `message_too_large` code, the broker delivery count, whether
  dead-lettering settled the entry and the error. Such entries never reach
  a `DeliveryValidator` or handler, so consumers could not report them
  before. An entry whose dead-lettering failed is observed again on each
  redelivery; deduplicate by ID or act only on `DeadLettered`.

## 2.5.0 - 2026-12-23

### Added

- Handlers can read which attempt they run as: `job.AttemptFromContext`
  returns a `job.Attempt` with `Delivery`, the backend's 1-based delivery
  count, and `Handler`, the 1-based execution within that delivery, which
  grows with each local retry `RetryCount` allows. The Queue sets it on every
  handler and Task context. Valkey Streams and NSQ record the delivery count
  through the new `Message.SetDeliveryAttempt`, and `Message.DeliveryAttempt`
  reads it, including from a `DeliveryValidator` and the Valkey attempt-limit
  resolver; other backends leave `Delivery` zero. `job.ContextWithAttempt`
  sets an attempt for custom runners, and `queuetest.Attempt` sets
  `Handler: 1` when its context carries none.

### Changed

- Run CI with this repository's own `scripts/check.sh` and standard tools
  pinned in `tools/go.mod`: `go vet`, race-enabled and `integration`-tagged
  tests for every module, glippy, govulncheck, gosec, gitleaks and apidiff,
  with Redis and Valkey as service containers and the TLS RabbitMQ adapter
  broker started by `scripts/rabbitmq-adapter.sh`. The repository no longer
  depends on go-library-tools; `.golib.yaml`, `modules.json`, `packages.json`,
  the root Makefile, the cspell setup, the API text baselines and the
  `.verification` evidence are removed.

## 2.4.0 - 2026-12-16

### Added

- `WithDelayedMaxLength` on the Redis Streams and Valkey Streams workers and
  the Valkey Streams publisher gives the delay store its own capacity, 100,000
  waiting jobs by default, instead of sharing the stream's `WithMaxLength`. A
  full delay store returns the new `ErrDelayStoreFull`, which also matches
  `ErrMaxCapacity`. Far-future jobs no longer fill the ready stream's limit.
- `Stats` on both stream workers reports `DelayedDepth`, the jobs waiting in
  the delay store, and `DelayedMoved`, the delayed jobs this Worker has moved
  to the stream since it started. `DelayedMoved` may undercount after an
  ambiguous move error; sum it across workers for a fleet view.

### Changed

- The delay store is bounded at 100,000 waiting jobs by default on both
  backends instead of following `WithMaxLength`. Three setups see a new or
  lower limit:
  - Redis Streams with the default `WithMaxLength(0)`, whose delay store was
    unbounded: keep it unbounded with `WithDelayedMaxLength(0)`.
  - Redis Streams with `WithMaxLength` above 100,000, whose delay store limit
    drops to 100,000: keep the old limit with `WithDelayedMaxLength(N)`.
  - Valkey Streams with `WithMaxLength` above 100,000: keep the old limit with
    `WithDelayedMaxLength(N)`.
- Valkey Streams users on the default `WithMaxLength` of 10,000 now get a
  delay store that holds up to 100,000 jobs, which can raise server memory
  use. Lower it with `WithDelayedMaxLength`.
- `QueueAt` on a full delay store now returns `ErrDelayStoreFull`, which wraps
  `ErrMaxCapacity`, where v2.3.0 returned `ErrMaxCapacity` itself. Callers
  that compare with `== ErrMaxCapacity` must switch to
  `errors.Is(err, ErrMaxCapacity)`.

## 2.3.0 - 2026-12-16

### Added

- `WithDelayedMoveMaxBytes` on the Redis Streams and Valkey Streams workers
  bounds the payload bytes one move of due delayed jobs appends to the stream,
  4 MiB by default. A batch stops before the job that would cross the bound,
  and the move script now fetches one due job at a time, so a call reads at
  most one job past the bound instead of loading up to 100 MiB of large jobs.
  A single job larger than the bound still moves, on its own.

## 2.2.0 - 2026-12-15

### Added

- Package `typed` adds typed jobs over JSON. `typed.Define[T](name)` names a
  job, `typed.Register` adds a handler to an explicit `typed.Registry`, whose
  `Handle` method is the run function, and `typed.Dispatch` encodes and admits
  a payload. A payload or handler of the wrong type does not compile. An
  unregistered job or undecodable payload fails as malformed with code
  `unknown_job` or `malformed_job` and is not retried, so consumers must
  register a job before producers dispatch it.
- Package `queuetest` adds `Recorder`, an in-memory publisher, with
  `AssertPushed`, `AssertPushedTimes`, `AssertNotPushed` and
  `AssertNothingPushed`, and `Attempt`, which runs one delivery through a
  registry and reports whether its failure is retryable or terminal. Tests no
  longer need generated mocks to check dispatched jobs.
- Delayed dispatch. `typed.WithDelay` and `typed.DelayUntil`,
  `Queue.QueueAt`, and `QueueAt` on the Redis Streams worker and the Valkey
  Streams worker and publisher hold a job in a sorted set next to the stream
  until its due time. Workers of the stream move due jobs into it about once a
  second. Other backends return the new `ErrUnsupported`, which matches
  `errors.ErrUnsupported`; a zero due time returns `ErrInvalidDueTime`.
  `core.DelayedWorker` is the worker extension behind it.
- `job.AllowOption` value methods `WithRetryCount`, `WithRetryDelay`,
  `WithRetryFactor`, `WithRetryMin`, `WithRetryMax`, `WithJitter`,
  `WithTimeout` and `WithMetadata` build per-message options without pointer
  helpers.
- Every cookbook recipe has a snippet that is compiled and, where it needs no
  server, run as an example or test.

### Deprecated

- `job.Int64`, `job.Float64`, `job.Time` and `job.Bool`. Use the
  `job.AllowOption` value methods instead, for example replace
  `job.AllowOption{RetryCount: job.Int64(3)}` with
  `job.AllowOption{}.WithRetryCount(3)`. The helpers are removed in v3.

## 2.1.0 - 2026-12-05

### Changed

- Release `adapters/rabbitmq/v2.0.0` and `adapters/service/v2.0.0` on root v2.
  The latest v1 release now receives security fixes through 2026-12-31.

### Fixed

- `Queue` and `Ring` no longer guard their own state with the `sync.Mutex`
  they embed, so a caller that locks it through the promoted `Lock`,
  `TryLock` or `Mutex` field can no longer block or deadlock the queue's
  scheduling, worker count or ring buffer. They use an unexported mutex
  instead.
- The default worker count is now `runtime.GOMAXPROCS(0)`, read when the
  options are built, instead of `runtime.NumCPU()`. It follows a container's
  CPU limit, so a pod limited to two CPUs on a large node no longer starts a
  worker for every CPU on the node.
- The default logger's `Fatal` and `Fatalf` now log an owned copy of the
  stack trace, so a concurrent call can no longer overwrite it through the
  shared buffer pool.

### Deprecated

- The embedded `sync.Mutex` of `Queue` and `Ring`, with its promoted `Lock`,
  `Unlock` and `TryLock` methods. It no longer guards anything and is removed
  in v3. Remove calls to `Lock`, `Unlock` and `TryLock`; no replacement is
  needed because the queue synchronizes its own state.

## 2.0.0 - 2026-10-22

### Changed

- Move the root module to `github.com/faustbrian/go-queue/v2`. Queue topology,
  message identity, retry policy, acknowledgement and shutdown order are
  unchanged.

### Removed

- Remove the deprecated root `redisstream` facade and the `queueservice` and
  `rabbitmq` compatibility modules. Import `adapters/redisstream`,
  `adapters/service` and `adapters/rabbitmq` instead.
- The independently versioned `adapters/rabbitmq` and `adapters/service`
  modules still build on root v1; keep their users on root v1 until their v2
  majors are published. The latest v1 release receives security fixes until
  then.

## 1.1.5 - 2026-10-22

### Changed

- Publish the current source and documentation with a fresh immutable tag.
- Build with Go 1.27.3 to address GO-2026-6809 in `crypto/x509`.
  Consumers should use Go 1.27.3 or newer.
- Publish independently versioned modules from the same source snapshot:
  - `adapters/rabbitmq/v1.1.0`.
  - `adapters/service/v1.1.0`.
  - `rabbitmq/v1.1.0`.
  - `queueservice/v1.1.0`.

## [1.1.4] - 2026-10-13

This entry records a prepared root patch; publication is separate. Adopt
`github.com/faustbrian/go-queue@v1.1.4` after its public tag and module are
available. Independently versioned adapters retain their existing releases.

### Changed

- Migrate the three public core-interface mock outputs to authenticated,
  explicitly selected MockGen v0.6.0 with reproducible directives and inputs.
  The inherited producer remains unknown. Interface and successful expectation
  behavior are preserved; mock arguments in GoMock unexpected-call and matcher
  diagnostics may now be formatted by type rather than struct contents.

### Source accountability

This root source includes the following 17 non-merge repository commits after
public root v1.1.3 (`376b2ea5c2bd25ace6af4374e464852203df1f8c`) through
`46f159c15cd1a86b53c925544d6c99cecf323e87`. They include earlier lifecycle,
dependency, adapter and tooling changes, not new mock-generator guarantees.
The current producer migration is outside this frozen range; other pending
Unreleased entries and prior release notes are retained.

- [e3c5c15171](https://github.com/faustbrian/go-queue/commit/e3c5c15171ff24b4bc3b818d332e5da283e76e80),
  [dc5bb3fde1](https://github.com/faustbrian/go-queue/commit/dc5bb3fde1353f45ed984537faf2d24764a930cf),
  [23f187cbb5](https://github.com/faustbrian/go-queue/commit/23f187cbb52289712f0aea5664bdf1a2a514f8f9).
- [0d0ecad6db](https://github.com/faustbrian/go-queue/commit/0d0ecad6db21a363f04d13c53e4ddf846492ecb8),
  [f7e5572851](https://github.com/faustbrian/go-queue/commit/f7e5572851aea5c3503b34dd822681fc346ad77b),
  [b1be10756a](https://github.com/faustbrian/go-queue/commit/b1be10756a7fece10b9d64bf0fabcd66874204c4).
- [8b304f2af9](https://github.com/faustbrian/go-queue/commit/8b304f2af938f028cdcf23abdc7c7d3011547f17),
  [466a9cb3f7](https://github.com/faustbrian/go-queue/commit/466a9cb3f7b1e8c840c1769f108dc0bc11eb4682),
  [9ecf0cbf75](https://github.com/faustbrian/go-queue/commit/9ecf0cbf75f8e396f49d384859089a3b62d3b7a7).
- [6671024a8f](https://github.com/faustbrian/go-queue/commit/6671024a8f22c5a5745f716aed832e1210e36369),
  [6c46a8298f](https://github.com/faustbrian/go-queue/commit/6c46a8298f5cb9037c43b441d9a4d3c57553bf0c),
  [4ee601dba4](https://github.com/faustbrian/go-queue/commit/4ee601dba449d60b0df99e071a90890ab0a6fd2e).
- [e37c6e1a72](https://github.com/faustbrian/go-queue/commit/e37c6e1a72512c4dacf5aabb29a8b86eaa4d2d7e),
  [2b3b8e44bb](https://github.com/faustbrian/go-queue/commit/2b3b8e44bbed087179ca53f0ede1276c63c25f1d),
  [6cf3b6d495](https://github.com/faustbrian/go-queue/commit/6cf3b6d495316533bb1461c4a769d19750312df1).
- [4a2d19f628](https://github.com/faustbrian/go-queue/commit/4a2d19f62886cf17d81e2e4d9ff537ed88ef6be7),
  [46f159c15c](https://github.com/faustbrian/go-queue/commit/46f159c15cd1a86b53c925544d6c99cecf323e87).

## Earlier unversioned notes (shipped by 1.1.4)

### Changed

- Clarify JSON envelope and borrowed payload ownership, bounded Ring defaults,
  cooperative handler cancellation and release waits, process-local management
  deduplication, stream transfer/replay windows, and backend-specific limits.

- Adopt NATS client 1.54.0, including its subscription-race fix, while
  retaining Core NATS transient delivery, reconnect, and bounded shutdown
  semantics.

- Adopt Redis client 9.23.0 while retaining queue APIs, message formats,
  explicit command retry policy, and caller-configured request and connect
  deadlines. Inherited socket read/write defaults change from three to five
  seconds; stalled Pub/Sub publishes can therefore wait longer. Pub/Sub
  health checks and reconnects use the driver's new bounded contexts.
  Inherited connection-pool waits change from four to six seconds and
  cluster state refreshes from ten to sixty seconds. Default TCP keepalive
  changes from five minutes to thirty seconds idle, with five-second probes
  and three failed probes before declaring a connection dead.

- Use qualified immutable source tooling in CI to keep mandatory analyzers
  compatible with patched Go. The checksum-pinned local release is unchanged.

- Select Go 1.27.2 for CI and the development workspace to include the
  crypto/tls fix for GO-2026-6607. Module language minimums stay at Go 1.27.0;
  applications must be rebuilt with a patched toolchain to receive the fix.

- Upgrade the hermetic NATS Server dependency to 2.15.0 and reconcile
  supporting dependency selections without changing the Core NATS worker
  API or message formats. Container integration remains pinned to 2.10.29.

### Fixed

- Wake graceful queue draining from idle retry waits without waiting for
  the polling interval. Preserve accepted Ring backlog and tasks already
  returned with a request error, and stop new external intake after closure.

### Added

- Add independently releasable `adapters/rabbitmq` and `adapters/service`
  modules while preserving the released v1 paths as deprecated compatibility
  facades.

## [1.1.3] - 2026-10-05

### Changed

- Refresh the Redis Streams conversion dependency and broker-test
  dependencies while retaining queue APIs and message formats.
- Refresh the shared CI workflow pin.

## [1.1.2] - 2026-10-01

### Security

- Enforce the documented no-redirect policy for authenticated management
  clients, including fleet requests, without mutating caller-owned clients.
- Keep queue-owned shutdown and recovered callback logs limited to stable
  operation text; preserve programmatic error causes and worker accounting.

## [1.1.0] - 2026-09-05

### Added

- Add target-oriented `adapters/redisstream` to the root module while
  preserving the released `redisstream` path as a deprecated compatibility
  facade.

### Changed

- Adopt the immutable `go-library-tools` v1.0.7 repository contract while
  retaining queue-owned API baselines, broker fixtures, and approved mutation
  evidence.
- Advance the repository contract to `go-library-tools` v1.3.0 while retaining
  queue-owned API baselines, broker fixtures, and approved mutation evidence.
- Advance the repository contract to `go-library-tools` v1.4.0, including
  strict online specification validation, while retaining queue-owned API
  baselines, broker fixtures, and approved mutation evidence.
- Resolve queue-service dependencies through their canonical public v1.0.0
  module identities instead of bootstrap-shadowed archives.
- Run the independently versioned modules through one checksum-verified shared
  workflow without changing their runtime APIs or backend behavior.
- Publish schema-v2 family, selection, ownership, lifecycle, compatibility,
  and delivery metadata for every releasable module and enforce it through
  local and required CI cohesion gates.

### Documentation

- Link the queue documentation to the immutable v1.3.0 Golib ecosystem index
  and package-family guidance.
- Advance the queue documentation links to the immutable v1.4.0 Golib
  ecosystem index and package-family guidance.

## [1.0.1] - 2026-08-28

### Added

- Add the independently versioned `rabbitmq` compatibility module over
  `go-rabbitmq-queues`, with explicit native policy, stable message identity,
  mandatory persistent publishing, confirmed retry and terminal replacement,
  bounded request bridging, and independent producer and consumer resources.

### Changed

- Run repository verification with Go 1.27.0 so the nested RabbitMQ adapter
  and CodeQL build use the toolchain required by the native queue dependency.

- Remove direct AMQP ownership from the root module. RabbitMQ adopters now use
  `github.com/faustbrian/go-queue/rabbitmq` as a nested release after upgrading
  the parent module to the release that excludes the former package archive.

### Documentation

- Align maintained documentation with the stable v1 release contract and
  remove obsolete candidate or verdict wording.

- Clarify how shared safety-policy updates are coordinated across standalone
  repositories.

- Replace archived monorepo links and completed execution artifacts with a
  standalone, human-oriented documentation structure.

## [1.0.0] - 2026-08-25

### Changed

- Upgrade `moby/go-archive` and `golang.org/x/crypto` to their current
  security-fixed releases and reconcile the resulting indirect dependency
  graph.

- Build CodeQL against a deterministic proxy of the current root module so
  nested modules never resolve stale public or bootstrap archives.

- Validate action pinning from the standalone repository root and leave
  repository-foundation policy to the authoritative repository contract.

- Exclude intentional nested modules from root local-proxy archives so local,
  bootstrap, CI, and public module checksums describe the same source
  boundary.

- Track the pinned documentation-tool lockfile so clean CI checkouts install
  the exact validated cspell dependency.

- Reconcile standalone dependency checksums against deterministic current
  module archives so CI, local verification, and release consumers resolve
  identical content.

- Harden standalone documentation validation with deterministic spelling and
  link checks, package-specific documentation gates, and repository-local
  contributor guidance.

### Documentation

- Replace obsolete standalone-repository links and workflow claims with
  monorepo-canonical targets and current release guidance.

- Link the package README to package-owned documentation.

### Added

- Add `managementhttp.NewFleetClient` for bounded dynamic worker discovery,
  fleet-wide status aggregation, worker-target routing, and queue or worker-group
  command fan-out. Acknowledgements require every current endpoint; partial and
  unavailable outcomes remain explicit, and callers retain ownership of TLS,
  discovery, and operation deadlines.

### Changed

- Publish the module from its standalone `github.com/faustbrian/go-queue` identity while preserving its documented API and behavior.
- Valkey Streams terminal delivery limits now accept one attempt, allowing a
  failed first handler execution to move directly to the dead-letter stream.
- Strengthen exact queue semantic, settlement-callback, retry, replay-lineage,
  failure-graph traversal, and metadata-boundary contracts while removing
  validation branches that were provably redundant with stricter aggregate
  limits.
- Preserve decodable NSQ dead-letter payloads through the maximum accepted
  source-message size and retain the backend default delay on every requeue
  path.
- Prove logger configuration, option ordering, lifecycle drain transitions,
  stack recovery, and in-memory queue boundaries with mutation-effective
  contracts.
- Management HTTP handlers, single-endpoint clients, and fleet clients now
  reject bearer tokens containing ASCII control characters before transport.
- Valkey Streams workers can now select a bounded terminal broker-delivery
  ceiling per decoded message with `WithDeliveryAttemptLimitResolver`.
  `WithDeadLetter` remains the default; unsafe resolver results or panics leave
  the source delivery pending and return a stable redacted error.
- Remove unused CLI-related indirect dependencies from canonical module
  metadata.
- Move the optional service and correlation lifecycle adapter into the
  independently versioned `queueservice` module. Core queue consumers no
  longer inherit unrelated service runtime dependencies.

- `Queue.CloseAdmission` now provides the prompt split phase used by service
  drain to reject submissions and stop backend intake without releasing the
  worker. `Queue.ReleaseContext` waits for accepted publishes and active
  handlers before release. Legacy `Release` retains its force-compatible
  behavior. Graceful withdrawal also releases a reserved management admission
  before the scheduler exits.
- `Queue.ReleaseContext` now contains concrete worker shutdown panics as the
  stable, secret-safe `ErrWorkerShutdownPanic` result and caches that terminal
  result across repeated release calls.
- Handler backoff now retries only retryable failures. Permanent, malformed,
  canceled, and infrastructure outcomes reach backend settlement after the
  first handler execution instead of repeating a known terminal or uncertain
  operation inside the same delivery.
- Redis Streams and Valkey Streams no longer use source `MAXLEN` trimming,
  which could delete accepted pending deliveries. Valkey source admission is
  hard-bounded; Redis direct enqueue is hard-bounded when configured, while
  cross-key administrative mutations preflight capacity without destructive
  trimming. Successful acknowledgement deletes a source entry only after
  every existing consumer group has settled it.
- Bound Redis and Valkey management page allocations to the package maximum
  and remove narrowing conversions from record and status pagination.
- Retry Valkey integration container startup, endpoint publication, and restart
  readiness failures, clean up partial containers, and retain connection errors
  for diagnosis.
- Retry NATS and Redis integration container startup after bounded host-port
  allocation races, clean up partially created containers between attempts,
  and keep Redis restart verification tolerant of loaded race-test hosts.
- Regenerated the complete documentation bundle from the current package
  documentation and release notes.
- Run the Redis Pub/Sub shutdown lifecycle benchmark once instead of allowing
  benchmark calibration to repeat its intentionally expensive untimed setup.
- NSQ statistics now synchronize with consumer initialization and shutdown so
  callers cannot observe a partially published consumer or trigger a data race.
- Reject malformed embedded job metadata explicitly in NSQ dead-letter wire
  boundary coverage.
- RabbitMQ restart integration now waits for a successful AMQP constructor
  after container restart instead of assuming container start implies protocol
  readiness under a concurrent full-backend test run.
- Valkey Streams retry and replay now carry bounded original/prior
  dead-letter identifiers and replay generation through native stream entries
  and repeated terminal records. Partial or overflowing lineage is rejected.
- Redis Streams dead-letter retry now carries bounded redrive lineage into the
  durable retry entry, matching replay behavior so another terminal failure
  retains its original and prior dead-letter identifiers.
- Redis Streams and Valkey Streams v1 management records now populate the
  last-delivery time from the package-owned settlement observation and include
  the configured management worker version when it is known.
- Exhausted NSQ and RabbitMQ deliveries now retain the terminal
  `attempts_exhausted` failure code even when the handler supplied a generic
  retryable code. RabbitMQ malformed attempt headers also retain their
  dedicated safe failure code.
- Valkey integration coverage now verifies that recovered handler panics are
  treated as permanent failures and dead-lettered instead of remaining
  pending for another consumer.
- Redis Streams and Valkey Streams record-read transport failures now expose
  secret-safe text and the stable `management.ErrManagementUnavailable`
  sentinel while preserving caller cancellation and the native cause for
  programmatic inspection.
- Valkey Streams record listings now use bounded native-ID cursors across the
  complete retained stream in either occurrence-time direction. Unsupported
  sort fields fail explicitly instead of sorting a truncated local snapshot.
- Valkey Streams source `WithMaxLength` no longer silently trims failure and
  dead-letter records; record eviction is disabled until explicitly enabled.
- Redis Streams source `WithMaxLength` no longer silently trims failure and
  dead-letter records. Record eviction is disabled unless explicitly enabled
  with exact maximum-count retention.
- NSQ now requeues retryable, canceled, and infrastructure failures under a
  bounded broker-attempt policy, then publishes a terminal envelope before
  finishing exhausted, permanent, or malformed source messages.
- RabbitMQ now declares a durable dead-letter exchange and queue by default.
  Retryable failures use confirmed republish with a bounded delivery-attempt
  header; exhausted, permanent, and malformed work is confirmed to the
  terminal destination before the source delivery is acknowledged.
- Redis Streams now defaults to bounded pending recovery and dead-letter
  policy instead of leaving failed and malformed entries indefinitely pending.
- Valkey record readers and the authenticated HTTP transport now preserve
  stable unsupported, not-found, malformed-cursor, unavailable, stale,
  conflict, partial, and unknown management outcomes through `errors.Is`.
- Added the `GO-SAFETY-1` ownership, concurrency, race, fuzz, resource, and
  benchmark standard with an executable `make safety` gate.
- Moved AI planning and hardening briefs into `.ai/` and clarified the
  separate purposes of ownership notices and detailed fork provenance.
- Valkey Streams now dead-letters explicitly permanent or malformed handler
  failures immediately, while canceled and infrastructure failures stay
  recoverable instead of becoming terminal through the attempt limit.

### Added

- `queueservice` producer and worker lifecycle adapters with explicit concrete
  resource ownership, publisher draining, service-context shutdown bounds, and
  correlation- and trace-aware publish and delivery helpers.
- Bounded correlation and W3C trace-context carriers in `job.Metadata`; every
  trusted delivery uses the existing correlation queue adapter to preserve its
  workflow while creating a distinct request ID and causation link. Optional
  trace propagation uses an explicit caller-owned OpenTelemetry propagator
  without global provider state.
- Additive `core.DeliveryValidator` support lets a worker validate one decoded
  delivery exactly once before the root queue starts handler timeout and retry
  execution. Classified validation failures proceed directly to settlement.
- Valkey Streams `WithCanceledDeadLetterCodes` for callers that need selected,
  owned cancellation outcomes such as handler deadlines to enter the terminal
  dead-letter path after attempt exhaustion. Unlisted cancellations and all
  infrastructure failures remain recoverable in the pending list.
- A producer-only Valkey Streams `Publisher` that validates and appends durable
  jobs without creating consumer groups or starting worker read and reclaim
  loops.
- Dedicated dead-letter incident/recovery and Laravel Horizon failed-job
  migration guides covering capability negotiation, privacy, retention,
  redrive, ambiguous outcomes, backup, rollback, and intentional differences.
- Stable public codes for unsupported payload versions, lease loss,
  dead-letter destination outages, and administrative quarantine. Durable
  backends now classify terminal-destination append failures and lost stream
  settlement ownership without exposing backend error text.
- Low-cardinality observer fields for the package-owned classification and safe
  failure code on retry, handler failure, acknowledgement failure, rejection,
  and rejection-failure events.
- A pinned, reproducible mutation gate covering failure classification, Redis
  record cursors, lineage/control decisions, root settlement/runtime semantics,
  Redis/Valkey status decisions, and the Valkey native transport at 100% mutant
  coverage and efficacy in pull-request and release CI.
- Rolling-compatible retention capability identifiers for exact count, time,
  and byte policies. Redis and Valkey Streams advertise exact count retention
  only when deliberately configured; absent time/byte capabilities remain an
  explicit unsupported result.
- Bounded optional `job.Metadata` for original job identity, payload schema and
  content type, enqueue time, retry policy, handler and job type, tags, trace,
  tenant, and producer version propagation into operational records.
- Redis Streams, Valkey Streams, and NSQ dead-letter records now populate
  supplied v1 job metadata while preserving broker source identity separately.
- Valkey Streams `WithRecordRetention` for deliberate exact maximum-count
  retention independent of source-stream trimming.
- Redis Streams `WithRecordRetention` for deliberate exact maximum-count
  retention independent of source-stream throughput trimming.
- NSQ `WithDeadLetter` terminal-topic configuration and `DecodeDeadLetter`
  conversion to hidden-by-default backend-neutral management records.
- RabbitMQ `DeadLetterConfig` and `WithDeadLetter` overrides for package-owned
  terminal topology, maximum delivery attempts, classification headers, and
  stable failure codes.
- Allowlisted Redis Streams replay with durable reject-or-replace duplicate
  tracking, bounded registry capacity, replay lineage propagation, and
  explicit partial outcomes at non-atomic Redis boundaries.
- Native Redis Streams retry, bounded bulk retry, delete, and confirmed
  record-purge commands with durable append-before-delete ordering, bounded
  in-memory idempotency, serialized mutations, and explicit partial outcomes.
- A bounded Redis Streams `management.RecordReader` with native-ID cursors,
  occurrence-time ordering, bounded search, strict v1 decoding, and explicit
  hidden/redacted/revealed payload inspection.
- Package-managed Redis Streams failure records, malformed-delivery handling,
  bounded `XAUTOCLAIM` recovery, classified terminal settlement, and
  append-before-ack dead-letter records.
- Error-aware delivery settlement callbacks, allowing durable adapters to
  receive classified handler outcomes without breaking legacy acknowledgers.
- Stable failure classifications and management outcome errors that preserve
  wrapped causes and resolve joined failures with safety-first precedence.
- Deterministic `management.ResolveFailure` classification/code selection for
  wrapped and joined failures, independent of join ordering.
- A versioned backend-neutral dead-letter envelope carrying bounded source,
  timing, classification, diagnostics, lineage, and retention metadata through
  the authenticated management transport.
- Versioned Valkey failure and dead-letter records that durably retain terminal
  classification, safe failure code, source identity, stream, consumer group,
  attempts, and broker-derived times while continuing to read legacy records.

- A reconciled dead-letter architecture with explicit state transitions,
  current backend paths, capability gaps, crash boundaries, and data-plane
  ownership.
- A focused dead-letter completion goal covering terminal settlement,
  backend capability parity, redrive safety, retention, and control-plane
  interoperability.
- A stable `management` package for rolling-version negotiation and
  fail-safe worker/control-plane capability intersection.
- Bounded management worker and queue status contracts with explicit support
  flags for backend-dependent queue measurements.
- Bounded status-reader pages for backend-neutral worker and queue
  observations with validated opaque cursors and adapter output.
- Bounded bearer-authenticated `managementhttp` worker and queue status
  transport with explicit snake-case JSON, strict decoding, request/output
  validation, cancellation, response limits, and secret-safe failures.
- Bounded bearer-authenticated `managementhttp` command transport implementing
  `management.Controller`, with strict request/result validation, correlated
  acknowledgements, cancellation, and secret-safe failures.
- Bounded bearer-authenticated `managementhttp` failure and dead-letter
  transport implementing `management.RecordReader`, with strict list and
  inspection validation and least-privilege payload disclosure.
- Validated management command and acknowledgement contracts with explicit
  action/target compatibility, deadlines, destructive-action confirmation,
  replay policy, redacted failure codes, and partial or unknown outcomes.
- Confirmed management bulk retry with a backend-owned selection capped at
  1,000 failure or dead-letter records.
- Revisioned desired-state reader, applier, and bounded reconciler contracts
  that reject rollback and same-revision conflicts, preserve retryability, and
  do not start hidden polling goroutines.
- Queue-owned worker lifecycle enforcement for pause, resume, drain, and
  terminate commands, including admission barriers, in-flight accounting,
  native backend status decoration, and durable desired-state application.
- Bounded failure and dead-letter listing, inspection, cursor, search, sort,
  adapter-output, and hidden-by-default payload disclosure contracts.
- Native Valkey failed-attempt retention and `management.RecordReader`
  inspection for failure and dead-letter streams, with bounded pagination,
  hidden-by-default payloads, and advertised backend capabilities.
- Native Valkey retry, bounded bulk retry, delete, and record-purge commands,
  including atomic active-failure redrive and explicit partial or unknown
  outcomes at backend ambiguity boundaries.
- Native Valkey replay to explicitly allowlisted streams, with source
  preservation and atomic reject-or-replace duplicate policy backed by a
  bounded durable registry.
- A native `valkey-go` standalone Streams worker with bounded,
  credential-safe configuration, package-owned stream semantics, deferred
  acknowledgement, stale-delivery reclaim, terminal dead-lettering, honest
  consumer-group statistics, and monotonic lifecycle counters.
- A shared stream-worker conformance suite that freezes package-owned Redis
  Streams and Valkey Streams lifecycle guarantees without coupling clients.
- External compile-time and source-level Streams API contracts that prevent
  native client types from entering stable queue signatures.
- An explicit API-compatibility gate in local, pull-request, and release
  automation for both native Streams backends.
- Complete Valkey 9 adoption, configuration, TLS, ACL, deployment, upgrade,
  observability, troubleshooting, recovery, migration, and example guidance.
- Valkey delivery, option, native-response, and settlement-state fuzz targets
  in the mandatory safety gate.
- Allocation-reporting Valkey enqueue, consume, reclaim, acknowledge, retry,
  and shutdown benchmarks.
- Valkey package-wide goroutine leak verification across success, failure,
  cancellation, reclaim, and forced-shutdown tests.
- A pinned Valkey 9.1 Testcontainers matrix covering native lifecycle, ACL,
  TLS, restart, network partition, reclaim races, poison handling, retries,
  dead-letter failures, and handler panics; its independent gate blocks
  releases alongside the retained Redis Streams integration gate.
- A standardized OSS repository skeleton covering policy, documentation,
  legal notices, Go tooling, pinned CI, security, and release automation.
- Evidence-driven audit and hardening goal covering lifecycle safety,
  backend-specific delivery semantics, failure injection, and operations.
- Consolidated core, Redis, Redis Streams, NATS, NSQ, and RabbitMQ packages.
- Error-returning backend constructors.
- Structured lifecycle observation.
- Explicit post-handler settlement for durable backends.
- Bounded backend connection, request, and NSQ touch configuration.
- Backend and logical queue identity on lifecycle events.
- Redis Streams group depth, lag, pending, and oldest-job-age statistics.
- Hermetic Redis and NATS scenarios plus Redis enqueue, consume, ack, retry,
  and shutdown benchmarks.
- Consistent repository automation for Go 1.25, CI, dependency review,
  guarded semantic releases, and generated portable AI documentation.
- Bounded non-panicking delivery decoding and fuzz targets for every backend.
- Lifecycle, failure-model, performance, integration-evidence, and hardening
  reports.
- Hermetic Sentinel, lossy-delivery, and same-endpoint broker restart evidence.

### Fixed

- Keep Valkey management pagination architecture-independent and validate
  delivery-attempt bounds before narrowing persisted values.
- Apply the configured Redis Streams command timeout to direct enqueue so a
  stalled append remains bounded consistently with source settlement and the
  Valkey Streams producer.
- Keep module-archive tests scoped to files shipped with the queue module;
  repository-root workflow policy remains owned by the root verification gate.
- Made in-memory ring shutdown completion durable so draining the final task
  cannot lose its wake-up when it races with the shutdown waiter.
- Handler panics, plain failures, acknowledgement failures, and rejection
  failures now cross logs, observations, and durable settlement as bounded
  safe classified errors while retaining programmatic causes.
- Fuzz gates now use one worker by default to avoid coordinator deadline
  shutdowns under shared-runner contention. `FUZZ_WORKERS` can raise the bound.
- Redis connection-error tests no longer depend on host scheduler timing.
- Backend integration matrices now run automatically for direct `main` and
  `develop` pushes in addition to pull requests and release verification.
- Timeout coverage now coordinates on context cancellation instead of racing
  scheduler timing against a fixed sleep.
- Valkey restart integration now waits for actual native-client readiness
  instead of assuming a fixed container startup delay.
- Valkey backend errors now retain programmatic causes while redacting native
  endpoint, credential, payload, and metadata text from public error strings.
- Redis connection setup now honors its timeout on all platforms without
  hidden dial retries.
- Redis Sentinel startup now rejects unreachable endpoint sets before creating
  go-redis failover pools that can outlive a canceled Windows dial.
- Redis Sentinel startup now validates the Sentinel protocol within the shared
  connection deadline before constructing failover pools.
- Queue-only benchmarks now size their ring for duration-based runs.
- Bound fuzz-smoke concurrency to avoid deadline flakes on high-core hosts.
- Custom metric collectors are now honored.
- Backend startup errors no longer continue with nil clients.
- Redis Streams, NSQ, and RabbitMQ no longer acknowledge before handling.
- Core NATS no longer rejects valid messages by calling its reply-based `Ack`.
- Malformed backend deliveries return decoding errors instead of zero-valued jobs.
- Repeated startup and release-before-start no longer duplicate schedulers or
  deadlock the in-memory ring.
- Callback and settlement panics are isolated without corrupting worker counts.
- Redis debug output no longer exposes credentials or connection strings.
- Redis Pub/Sub constructors now await subscription acknowledgement before an
  immediate publish can proceed.
- Redis Streams consumes pre-start work and does not duplicate PEL entries on
  shutdown.
- RabbitMQ publishes persistent jobs, waits for publisher confirms, rejects
  malformed deliveries without requeue, and bounds publish waits.
- NSQ finishes malformed poison messages instead of redelivering forever.
- Network messages, retry metadata, scheduler intervals, and default in-memory
  admission now have explicit safety bounds.
- NSQ startup and Redis Streams reader shutdown are serialized with teardown;
  Core NATS drains callbacks without duplicate completion-channel closes.
- RabbitMQ establishes its queue binding before confirmed publication.
- Credential-bearing Redis, NATS, and RabbitMQ client errors are redacted while
  retaining their causes for programmatic inspection.
- Queue request wake-ups now converge on one shutdown check so full-coverage CI
  results do not depend on scheduler selection between simultaneously ready
  channels.

[1.1.2]: https://github.com/faustbrian/go-queue/compare/v1.1.1...v1.1.2
[1.1.0]: https://github.com/faustbrian/go-queue/releases/tag/v1.1.0
[1.0.1]: https://github.com/faustbrian/go-queue/releases/tag/v1.0.1
[1.0.0]: https://github.com/faustbrian/go-queue/releases/tag/v1.0.0
[1.1.3]: https://github.com/faustbrian/go-queue/releases/tag/v1.1.3
