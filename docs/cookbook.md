# Scenario cookbook

[Documentation index](README.md)

Each recipe ends with a snippet that is compiled and run as an example or test
in [`cookbook_example_test.go`](../cookbook_example_test.go) and
[`cookbook_test.go`](../cookbook_test.go). Snippets that need a server are
compiled but not run.

## Fixed-delay retries

Set a retry count and a fixed retry delay with the `job.AllowOption` value
methods. The total timeout covers handler execution and retry waits.

<!-- snippet: Example_fixedDelayRetries -->
```go
var attempts atomic.Int32
done := make(chan struct{})
q := queue.NewPool(1)
defer q.Release()

err := q.QueueTask(func(context.Context) error {
	if attempts.Add(1) < 3 {
		return errors.New("temporarily unavailable")
	}
	close(done)
	return nil
}, job.AllowOption{}.
	WithRetryCount(2).
	WithRetryDelay(10*time.Millisecond).
	WithTimeout(time.Second))
if err != nil {
	log.Fatal(err)
}
<-done
fmt.Println("attempts:", attempts.Load())
```

## Exponential backoff

Leave the retry delay at zero and set `WithRetryMin`, `WithRetryMax`,
`WithRetryFactor`, and optionally `WithJitter`. Jitter is recommended for
shared downstream outages.

<!-- snippet: Example_exponentialBackoff -->
```go
var attempts atomic.Int32
done := make(chan struct{})
q := queue.NewPool(1)
defer q.Release()

err := q.QueueTask(func(context.Context) error {
	if attempts.Add(1) < 4 {
		return errors.New("downstream outage")
	}
	close(done)
	return nil
}, job.AllowOption{}.
	WithRetryCount(5).
	WithRetryMin(time.Millisecond).
	WithRetryMax(20*time.Millisecond).
	WithRetryFactor(2).
	WithJitter(true).
	WithTimeout(time.Second))
if err != nil {
	log.Fatal(err)
}
<-done
fmt.Println("attempts:", attempts.Load())
```

## Graceful service shutdown

Stop accepting new application requests, call `Queue.ReleaseContext`, and
bound the outer service shutdown deadline above the longest job timeout. A
handler must honor its context for prompt cancellation.

<!-- snippet: Example_gracefulServiceShutdown -->
```go
q := queue.NewPool(2)
if err := q.QueueTask(func(ctx context.Context) error {
	select {
	case <-time.After(10 * time.Millisecond):
		fmt.Println("job finished")
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}, job.AllowOption{}.WithTimeout(time.Second)); err != nil {
	log.Fatal(err)
}

ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
if err := q.ReleaseContext(ctx); err != nil {
	log.Fatal(err)
}
err := q.QueueTask(func(context.Context) error { return nil })
fmt.Println("after release:", errors.Is(err, queue.ErrQueueShutdown))
```

## Poison messages

Set finite package and backend retry counts and observe `handler_failed` plus
`rejected`. v1 does not hide backend dead-letter differences: configure the
RabbitMQ adapter `DeadLetterConfig`, NSQ `WithDeadLetter`, or Redis Streams record
operations explicitly.

Valkey Streams provides a bounded built-in terminal policy through
`WithDeadLetter(stream, attempts)`. Failed work remains pending until reclaim;
the terminal attempt appends to the dead-letter stream before acknowledging
the source. Deduplicate dead letters by `original_id` because an ambiguous
source acknowledgement can repeat the append.
When one stream carries message classes with different terminal ceilings, add
`WithDeliveryAttemptLimitResolver` and derive the limit from bounded immutable
job metadata. Invalid results and resolver panics leave the delivery pending
instead of silently applying the wrong policy.

<!-- snippet: Example_poisonMessages -->
```go
worker, err := valkeystream.NewWorkerE(
	valkeystream.WithAddress("127.0.0.1:6379"),
	valkeystream.WithStreamName("orders"),
	valkeystream.WithDeadLetter("orders-dead", 5),
	valkeystream.WithRunFunc(func(_ context.Context, task core.TaskMessage) error {
		if len(task.Payload()) == 0 {
			return management.NewFailure(
				management.ClassificationPermanent, "empty_order", errors.New("empty order"),
			)
		}
		return nil
	}),
)
if err != nil {
	log.Fatal(err)
}
q, err := queue.NewQueue(queue.WithWorker(worker), queue.WithObserver(
	queue.ObserverFunc(func(event queue.Event) {
		if event.Kind == queue.EventHandlerFailed {
			log.Printf("handler failed: %s/%s", event.Classification, event.FailureCode)
		}
	}),
))
if err != nil {
	log.Fatal(err)
}
q.Start()
defer q.Release()
```

## Valkey crash recovery

Use a unique consumer name per process and configure `WithReclaim` above the
longest valid handler runtime. A replacement process in the same group claims
idle pending work with `XAUTOCLAIM`. Never use a short reclaim threshold as a
substitute for handler cancellation; it can create concurrent duplicates.

<!-- snippet: Example_valkeyCrashRecovery -->
```go
worker, err := valkeystream.NewWorkerE(
	valkeystream.WithAddress("127.0.0.1:6379"),
	valkeystream.WithStreamName("orders"),
	valkeystream.WithGroup("order-workers"),
	valkeystream.WithConsumer("orders-pod-7f9c"),
	// Reclaim entries idle for 10 minutes, checking every 30 seconds.
	valkeystream.WithReclaim(10*time.Minute, 30*time.Second, 16),
)
if err != nil {
	log.Fatal(err)
}
q, err := queue.NewQueue(queue.WithWorker(worker))
if err != nil {
	log.Fatal(err)
}
q.Start()
defer q.Release()
```

## Duplicate protection

Include an application job identifier in the payload and enforce idempotency at
the side-effect boundary. Broker acknowledgement is not a transaction with your
database or external API.

<!-- snippet: Example_duplicateProtection with chargeCard,chargeCardJob,paymentLedger -->
```go
type chargeCard struct {
	PaymentID string `json:"payment_id"`
	Cents     int64  `json:"cents"`
}

var chargeCardJob = typed.Define[chargeCard]("charge-card")

type paymentLedger struct{ charged map[string]bool }

ledger := &paymentLedger{charged: map[string]bool{}}
delivered := make(chan struct{}, 2)
registry := typed.NewRegistry()
if err := typed.Register(registry, chargeCardJob, func(_ context.Context, charge chargeCard) error {
	defer func() { delivered <- struct{}{} }()
	if ledger.charged[charge.PaymentID] {
		return nil // A redelivery of work that already succeeded.
	}
	ledger.charged[charge.PaymentID] = true
	fmt.Println("charged", charge.PaymentID, charge.Cents)
	return nil
}); err != nil {
	log.Fatal(err)
}
q := queue.NewPool(1, queue.WithFn(registry.Handle))
defer q.Release()

charge := chargeCard{PaymentID: "pay-81", Cents: 4999}
for range 2 { // The same job delivered twice, as after an ambiguous acknowledgement.
	if err := typed.Dispatch(context.Background(), q, chargeCardJob, charge); err != nil {
		log.Fatal(err)
	}
}
<-delivered
<-delivered
```

## Typed jobs

Define each job once with `typed.Define`, register its handler with
`typed.Register`, and pass `registry.Handle` as the run function. `typed.Dispatch`
encodes the payload as JSON, so the application writes no encoding code, and
the compiler rejects a payload or handler of the wrong type. A delivery whose
job has no handler, or whose payload does not decode, fails as malformed and
is not retried, so deploy consumers that register a new job before producers
dispatch it.

<!-- snippet: Example_typedJobs with welcomeEmail,sendWelcome -->
```go
type welcomeEmail struct {
	Address string `json:"address"`
}

var sendWelcome = typed.Define[welcomeEmail]("send-welcome")

registry := typed.NewRegistry()
handled := make(chan struct{})
if err := typed.Register(registry, sendWelcome, func(_ context.Context, email welcomeEmail) error {
	fmt.Println("welcome", email.Address)
	close(handled)
	return nil
}); err != nil {
	log.Fatal(err)
}
q, err := queue.NewQueue(queue.WithWorker(queue.NewRing(queue.WithFn(registry.Handle))))
if err != nil {
	log.Fatal(err)
}
q.Start()
defer q.Release()

if err := typed.Dispatch(context.Background(), q, sendWelcome,
	welcomeEmail{Address: "ada@example.com"}); err != nil {
	log.Fatal(err)
}
<-handled
```

## Delayed dispatch

Pass `typed.WithDelay` or `typed.DelayUntil` to hold a job until its due time.
Redis Streams and Valkey Streams keep delayed jobs in a sorted set next to the
stream; any worker of that stream moves due jobs into it about once a second,
so delivery happens at or after the due time. Other backends return
`queue.ErrUnsupported`. Without the typed layer, call `Queue.QueueAt` or the
Valkey Streams `Publisher.QueueAt`.

<!-- snippet: Example_delayedDispatch -->
```go
publisher, err := valkeystream.NewPublisherE(
	valkeystream.WithAddress("127.0.0.1:6379"),
	valkeystream.WithStreamName("emails"),
)
if err != nil {
	log.Fatal(err)
}
defer func() { _ = publisher.Shutdown() }()

err = typed.Dispatch(context.Background(), publisher, sendWelcome,
	welcomeEmail{Address: "ada@example.com"},
	typed.WithDelay(15*time.Minute))
if errors.Is(err, queue.ErrUnsupported) {
	log.Fatal("this backend cannot delay jobs")
}
if err != nil {
	log.Fatal(err)
}
```

## Testing dispatched jobs

Give application code a `typed.Publisher` and pass a `queuetest.Recorder` in
tests. `AssertPushed`, `AssertPushedTimes`, `AssertNotPushed` and
`AssertNothingPushed` check what was dispatched without generated mocks or a
backend.

<!-- snippet: TestCookbookTestingDispatchedJobs with signupService,signupService.Register -->
```go
type signupService struct{ jobs typed.Publisher }

func (s signupService) Register(ctx context.Context, address string) error {
	return typed.Dispatch(ctx, s.jobs, sendWelcome, welcomeEmail{Address: address})
}

recorder := queuetest.NewRecorder()
service := signupService{jobs: recorder}

if err := service.Register(t.Context(), "ada@example.com"); err != nil {
	t.Fatal(err)
}

queuetest.AssertPushed(t, recorder, sendWelcome, func(email welcomeEmail) bool {
	return email.Address == "ada@example.com"
})
queuetest.AssertPushedTimes(t, recorder, sendWelcome, 1)
```

## Checking retry behavior

`queuetest.Attempt` runs one delivery through a registry the way a worker
would. Its result reports whether a failure is retried or terminal.

<!-- snippet: TestCookbookCheckingRetryBehavior with chargeCardHandler -->
```go
func chargeCardHandler(_ context.Context, charge chargeCard) error {
	if charge.Cents <= 0 {
		return management.NewFailure(
			management.ClassificationPermanent, "invalid_amount", errors.New("amount must be positive"),
		)
	}
	if charge.PaymentID == "busy" {
		return errors.New("payment provider busy")
	}
	return nil
}

registry := typed.NewRegistry()
if err := typed.Register(registry, chargeCardJob, chargeCardHandler); err != nil {
	t.Fatal(err)
}

queuetest.Attempt(t.Context(), registry, chargeCardJob, chargeCard{PaymentID: "pay-1", Cents: 0}).
	AssertTerminal(t)
queuetest.Attempt(t.Context(), registry, chargeCardJob, chargeCard{PaymentID: "busy", Cents: 100}).
	AssertRetryable(t)
```
