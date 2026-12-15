package queue_test

// The examples in this file are the runnable snippets of docs/cookbook.md.
// Keep each recipe's snippet in that document identical to its example here.

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	queue "github.com/faustbrian/go-queue/v2"
	"github.com/faustbrian/go-queue/v2/core"
	"github.com/faustbrian/go-queue/v2/job"
	"github.com/faustbrian/go-queue/v2/management"
	"github.com/faustbrian/go-queue/v2/typed"
	"github.com/faustbrian/go-queue/v2/valkeystream"
)

// Example_fixedDelayRetries retries a failing handler twice with a fixed
// 10ms pause between attempts.
func Example_fixedDelayRetries() {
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
	// Output: attempts: 3
}

// Example_exponentialBackoff leaves RetryDelay at zero so retries back off
// from RetryMin, multiplied by RetryFactor up to RetryMax, with jitter.
func Example_exponentialBackoff() {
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
	// Output: attempts: 4
}

// Example_gracefulServiceShutdown stops admission, then drains admitted work
// within a deadline longer than the longest job timeout.
func Example_gracefulServiceShutdown() {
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
	// Output:
	// job finished
	// after release: true
}

// Example_poisonMessages bounds retries and dead-letters the terminal attempt
// on Valkey Streams. A permanent failure skips the remaining retries.
func Example_poisonMessages() {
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
}

// Example_valkeyCrashRecovery gives each process a unique consumer name and
// reclaims work idle longer than the longest valid handler runtime.
func Example_valkeyCrashRecovery() {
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
}

type chargeCard struct {
	PaymentID string `json:"payment_id"`
	Cents     int64  `json:"cents"`
}

var chargeCardJob = typed.Define[chargeCard]("charge-card")

// chargeCardHandler rejects an invalid amount permanently and reports a busy
// payment provider as retryable.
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

// paymentLedger stands in for the application's database.
type paymentLedger struct{ charged map[string]bool }

// Example_duplicateProtection carries an application job identifier in the
// payload and enforces idempotency where the side effect happens, so a
// redelivered job charges the card once.
func Example_duplicateProtection() {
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
	// Output: charged pay-81 4999
}

type welcomeEmail struct {
	Address string `json:"address"`
}

var sendWelcome = typed.Define[welcomeEmail]("send-welcome")

// Example_typedJobs registers a typed handler and dispatches a typed job
// without hand-written encoding.
func Example_typedJobs() {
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
	// Output: welcome ada@example.com
}

// Example_delayedDispatch holds a typed job in the Valkey Streams delay store
// for fifteen minutes. A worker of the same stream delivers it afterwards.
func Example_delayedDispatch() {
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
}
