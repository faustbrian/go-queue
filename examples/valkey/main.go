// Command valkey demonstrates separately owned Valkey producer and worker
// connections. It requires a reachable server; handlers must make effects
// idempotent across redelivery and honor cancellation in application calls.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	queue "github.com/faustbrian/go-queue/v2"
	"github.com/faustbrian/go-queue/v2/core"
	"github.com/faustbrian/go-queue/v2/job"
	"github.com/faustbrian/go-queue/v2/valkeystream"
)

type order []byte

func (o order) Bytes() []byte { return o }

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	consumer := os.Getenv("VALKEY_CONSUMER")
	if consumer == "" {
		consumer = "orders-local"
	}
	worker, err := valkeystream.NewWorkerE(
		valkeystream.WithAddress(env("VALKEY_ADDRESS", "127.0.0.1:6379")),
		valkeystream.WithAuthentication("default", os.Getenv("VALKEY_PASSWORD")),
		valkeystream.WithStreamName("orders"),
		valkeystream.WithGroup("order-workers"),
		valkeystream.WithConsumer(consumer),
		valkeystream.WithReclaim(30*time.Second, 5*time.Second, 16),
		valkeystream.WithFailureStream("orders-failures"),
		valkeystream.WithDeadLetter("orders-dead", 5),
		valkeystream.WithShutdownTimeout(15*time.Second),
		valkeystream.WithRunFunc(func(ctx context.Context, task core.TaskMessage) error {
			// Production handlers must make this side effect idempotent.
			log.Printf("process order %q", task.Payload())
			return nil
		}),
	)
	if err != nil {
		log.Fatal(err)
	}

	q, err := queue.NewQueue(
		queue.WithWorker(worker), queue.WithWorkerCount(8),
		queue.WithLogger(queue.NewLogger()),
	)
	if err != nil {
		log.Fatal(err)
	}
	q.Start()

	publisher, err := valkeystream.NewPublisherE(
		valkeystream.WithAddress(env("VALKEY_ADDRESS", "127.0.0.1:6379")),
		valkeystream.WithAuthentication("default", os.Getenv("VALKEY_PASSWORD")),
		valkeystream.WithStreamName("orders"),
	)
	if err != nil {
		log.Fatal(err)
	}
	options := job.AllowOption{}.
		WithRetryCount(3).
		WithRetryDelay(250 * time.Millisecond).
		WithTimeout(10 * time.Second)
	if err = publisher.Queue(order("order-42"), options); err != nil {
		log.Printf("enqueue: %v", err)
	}
	if err = publisher.Shutdown(); err != nil {
		log.Printf("publisher shutdown: %v", err)
	}

	<-ctx.Done()
	q.Release()
	fmt.Println("Valkey worker stopped")
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
