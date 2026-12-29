// Package batch polls a caller-owned source and drains each result before
// requesting more work. It does not claim, acknowledge or retry individual items.
package batch

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ErrInvalidOptions reports an invalid polling interval, worker count or callback.
var ErrInvalidOptions = errors.New("batch: invalid polling options")

// Options describes one poller. All callbacks receive the caller's context.
type Options[T any] struct {
	// Interval is the positive delay after a batch, including failed and empty lists.
	Interval time.Duration
	// Workers limits concurrent calls to Handle and must be positive.
	Workers int
	// List returns one bounded batch. Its items must remain valid until the
	// batch completes. The caller chooses the limit and owns any durable claims.
	List func(context.Context) ([]T, error)
	// Handle owns the outcome of one item. Concurrent calls may finish in any order.
	Handle func(context.Context, T)
	// ListFailed observes a list error once, synchronously. A failed list's
	// partial results are discarded.
	ListFailed func(context.Context, error)
}

// Poll lists immediately, waits for all handlers to return, then waits Interval
// before listing again. Invalid options return ErrInvalidOptions before listing.
// Cancellation stops further polling and interrupts pending dispatch and delay.
// Handlers already admitted may still run. Poll returns nil only after they drain.
// Callbacks must honor cancellation or bound their own cleanup; Poll never detaches
// a callback or settles an item on its behalf.
func Poll[T any](ctx context.Context, options Options[T]) error {
	if options.Workers <= 0 || options.Interval <= 0 ||
		options.List == nil || options.Handle == nil || options.ListFailed == nil {
		return ErrInvalidOptions
	}
	for ctx.Err() == nil {
		items, err := options.List(ctx)
		if err != nil {
			options.ListFailed(ctx, err)
		} else {
			dispatch(ctx, items, options)
		}

		timer := time.NewTimer(options.Interval)
		select {
		case <-ctx.Done():
			timer.Stop()

			return nil
		case <-timer.C:
		}
	}

	return nil
}

func dispatch[T any](ctx context.Context, items []T, options Options[T]) {
	if len(items) == 0 || ctx.Err() != nil {
		return
	}

	// The listing goroutine is the sole sender and closer. An unbuffered
	// handoff leaves undispatched items with the source on cancellation.
	jobs := make(chan T)
	var workers sync.WaitGroup
	for range min(options.Workers, len(items)) {
		workers.Go(func() {
			for item := range jobs {
				options.Handle(ctx, item)
			}
		})
	}
	defer func() {
		close(jobs)
		workers.Wait()
	}()
	for _, item := range items {
		if ctx.Err() != nil {
			return
		}
		select {
		case jobs <- item:
		case <-ctx.Done():
			return
		}
	}
}
