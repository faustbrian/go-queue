# Redis Streams setup

[Documentation index](../README.md) · [Backend selection](../backend-support.md)

Import `github.com/faustbrian/go-queue/v2/adapters/redisstream` as
`redisstream`. It requires Redis 6.2 or later, because reclaim uses
`XAUTOCLAIM`. The former `/redisstream` compatibility path was removed in v2.
Configure a stream, group, and unique
consumer name.

Use `WithConnectTimeout`, `WithRequestTimeout`, and `WithBlockTime` to bound
startup, queue polling, and Redis blocking reads. `Worker.Stats(ctx)` reports
consumer-group pending work, lag, total outstanding depth, oldest-job age,
`DelayedDepth`, the jobs waiting in the delay store, and `DelayedMoved`,
the delayed jobs this Worker has moved to the stream since it started; it may undercount after an ambiguous move error, so sum it across workers for a fleet view; depth is `-1` when Redis cannot determine lag.

Messages are read with `XREADGROUP` and acknowledged only after handler success.
Failed attempts append version-1 records to the configured failure stream.
`XAUTOCLAIM` reassigns sufficiently idle pending entries in bounded batches.
Retryable failures dead-letter at the exact configured PEL delivery limit;
permanent and malformed failures dead-letter immediately. Canceled and
infrastructure failures remain pending even at the limit. Ordering is stream
ordered but concurrent consumers and retries change processing completion order.

The defaults are a 30-second minimum reclaim idle time, one-second reclaim
interval, batch size 16, five delivery attempts, five-second settlement command
timeout, and `<source>-failures` / `<source>-dead` record streams. Override them
with `WithReclaim`, `WithFailureStream`, `WithDeadLetter`, and
`WithCommandTimeout`. Stream names must be distinct, attempts must be at least
two, and reclaim/timeout bounds must be positive. Invalid policy fails before
Redis is dialed.

`WithMaxLength` no longer enables source `MAXLEN` trimming. A positive value is
a hard, atomic direct-enqueue capacity; direct enqueue returns
`queue.ErrMaxCapacity` instead of evicting accepted work. Zero retains the
legacy unbounded mode. Successful acknowledgement deletes the source body only
after every consumer group that already exists on the stream has delivered and
settled it. Create required groups before admitting work.

Cross-key administrative retry and replay cannot make a single atomic capacity
decision on Redis Cluster. They preflight the destination length, reject known
capacity exhaustion, and never trim accepted source entries. A concurrent
external producer can cause a bounded-capacity overrun, so deployments that
require a strict bound must serialize administrative and normal admission or
use the standalone Valkey Streams backend.

Failure and dead-letter retention is independent of source-stream
`WithMaxLength`. It is disabled by default so throughput configuration cannot
silently evict operational records. `WithRecordRetention(maxRecords)`
deliberately enables exact Redis `MAXLEN` trimming for both record streams.
Exact trimming is used because approximate trimming may exceed a configured
small maximum. Manual confirmed purge is also supported. Time-based expiry and
maximum-byte retention are unsupported, and count-based eviction cannot assign
an honest per-record retention deadline.
Workers advertise `retention_count` only when this option is enabled and always
advertise `purge` when management is configured. They do not advertise
`retention_time` or `retention_bytes`.

Groups begin at stream ID `0`, so work queued before the first consumer starts
is visible. Malformed entries append a bounded record before source
acknowledgement. Oversized poison entries omit their body from the dead-letter
copy. Failure and dead-letter records retain the source ID, stream, consumer
group, server delivery count, classification, safe code, and envelope version.
Validated `job.Metadata` fields are reconstructed from the bounded job envelope
without decoding the arbitrary job payload. Producer original identity remains
separate from the Redis source stream ID, and unknown metadata is not invented.
Integration evidence uses Redis 6.2.22 and `go-redis/v9` 9.19.0.
Queued backlog and pending entries are retained across a same-endpoint Redis
restart and reclaimed after the configured idle threshold.
Credential-bearing Redis URL failures return sanitized constructor text.

Record append and source acknowledgement are not atomic, including in Redis
Cluster where cross-slot scripts cannot be assumed. Append failure leaves the
source pending. Process death or an acknowledgement error after append can
leave both the record and source pending; the original stream ID is the
duplicate-detection identity. Exactly-once dead-lettering is not claimed.

The worker implements `management.RecordReader` and advertises `failures` and
`dead_letters` when management status is enabled. Listing uses bounded native
Redis-ID cursors, supports ascending or descending occurrence-time order, and
scans at most four times the requested page size for search. Redis cannot
honestly sort bounded pages by attempts or queue, so those sorts return
`management.ErrInvalidFilter`. Payloads are hidden in lists and require an
explicit privileged inspect request to reveal.
Record-reader connection failures return secret-safe text and satisfy
`errors.Is(err, management.ErrManagementUnavailable)`; caller cancellation is
preserved separately.

The worker also implements native record mutations through
`management.Controller`. Retry appends a new source-stream entry before
deleting its failure or dead-letter record. Active failures are retried only
while their original entry remains in the configured consumer group's PEL;
otherwise the command is rejected as stale. Bulk retry is confirmed and
bounded by the command selection limit. Delete and confirmed purge affect only
failure or dead-letter record streams; queue purge is unsupported. Commands
are serialized and retained in a bounded in-memory idempotency registry. A
failure after enqueue reports a partial result rather than claiming success.
Because the command registry is process-local, operators must reconcile
partial outcomes by record and source identity after restart.

`WithReplayDestinations` enables replay only for an explicit bounded stream
allowlist. Replay retains its source record, writes the destination before
updating a durable duplicate registry, and propagates bounded original/prior
dead-letter identity plus replay generation into later terminal records.
Reject-duplicate leaves the registered destination entry intact;
replace-duplicate appends the replacement before removing the prior entry.
Redis Cluster cannot assume cross-slot scripts, so destination, registry, and
replacement deletion are deliberately non-atomic. Process death can leave a
duplicate destination entry, but cannot delete the source or prior replay
before the replacement is durable. Returned partial outcomes require operator
reconciliation. Exactly-once replay is not claimed.

For external lifecycle control, construct a `management.WorkerLifecycle` and
pass it to the root queue with `queue.WithWorkerLifecycle`. Supply that root
queue, not the Redis client, as the `managementhttp` status provider and
controller. Redis Streams owns the native measurements; the root queue owns
pause, resume, drain, and terminate admission semantics.

## Delayed dispatch

`Worker.QueueAt(ctx, task, at)` holds a job in a sorted set next to the stream
until its due time; `Queue.QueueAt` and `typed.Dispatch` with `typed.WithDelay`
or `typed.DelayUntil` use it. The set is named `{<stream>}:delayed`, or
`<stream>:delayed` when the stream name already has a hash tag, so it shares
the stream's cluster hash slot. A stream name containing `}` without a valid
hash tag, such as `x}y` or `{}jobs`, could not share that slot, so `QueueAt`
returns `ErrUnsupported` for it. Each score is the due time in Unix
milliseconds.

Like reclaim, delayed dispatch needs Redis 6.2 or later. Every worker of the
stream moves due jobs into the stream about once a second, in batches of 100,
with one atomic script that appends each job and removes it from the set, so
concurrent workers never append a job twice. Each batch also stops before the
job that would take its payload over 4 MiB; `WithDelayedMoveMaxBytes` changes
that bound. The script fetches one due job at a time, so a call reads at most
one job past the bound and holds one batch of payload, not a full batch of 100
large jobs. A single job larger than the bound still moves, on its own. A job
is therefore delivered at or after its due time, normally within a second plus
the read block time. The move script compares due times with the server's
`TIME`, so every worker uses one clock; the producer rounds the due time up to
the next millisecond, so a job is never moved early. Keep producer clocks
synchronized with the server for an accurate delay. A delayed job waits until a
worker of its stream runs.

The delay store has its own capacity, `WithDelayedMaxLength`, which defaults to
100,000 waiting jobs and is separate from `WithMaxLength`. Zero removes the
bound. A full delay store rejects `QueueAt` with `ErrDelayStoreFull`, which
also matches `ErrMaxCapacity`, so far-future jobs cannot fill the ready
stream's admission limit. Every producer and worker of a stream must use the
same `WithDelayedMaxLength`, because the cap is checked by whichever client
calls `QueueAt`. A full stream leaves due jobs waiting in the delay store until
it has room. `Stats` reports `DelayedDepth`, the number of jobs waiting in the
delay store, and `DelayedMoved`, the delayed jobs this Worker has moved to the
stream since it started; it may undercount after an ambiguous move error, so
sum it across workers for a fleet view; delayed jobs count towards the stream's
depth only once moved.
