package batch_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/faustbrian/go-queue/v2/batch"
)

func TestPollWaitsForCompletionBeforeStartingTheDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		var listed []time.Duration
		var handled []int
		err := batch.Poll(ctx, batch.Options[int]{
			Workers: 1, Interval: time.Second,
			List: func(context.Context) ([]int, error) {
				listed = append(listed, time.Since(start))
				switch len(listed) {
				case 1:
					return []int{1, 2}, nil
				case 2:
					return nil, nil
				default:
					cancel()
					return []int{3}, nil
				}
			},
			Handle: func(_ context.Context, item int) {
				time.Sleep(2 * time.Second)
				handled = append(handled, item)
			},
			ListFailed: func(_ context.Context, err error) { t.Errorf("unexpected list failure: %v", err) },
		})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(listed, []time.Duration{0, 5 * time.Second, 6 * time.Second}) {
			t.Fatalf("list times = %v, want 0s, 5s, 6s", listed)
		}
		if !slices.Equal(handled, []int{1, 2}) {
			t.Fatalf("handled %v, want [1 2]", handled)
		}
	})
}

func TestPollReportsTheOriginalListFailureAndDiscardsPartialResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		failure := errors.New("list failed")
		var calls, failures int
		var handled []string
		start := time.Now()
		err := batch.Poll(ctx, batch.Options[string]{
			Workers: 1, Interval: time.Second,
			List: func(context.Context) ([]string, error) {
				calls++
				if calls == 1 {
					return []string{"partial"}, failure
				}
				if calls > 2 {
					cancel()
					t.Error("unexpected third list")
				}
				return []string{"next"}, nil
			},
			Handle: func(_ context.Context, item string) {
				handled = append(handled, item)
				cancel()
			},
			ListFailed: func(call context.Context, cause error) {
				failures++
				if call != ctx || cause != failure {
					t.Errorf("list failed with a different context or cause: %v", cause)
				}
				time.Sleep(time.Second)
			},
		})
		if err != nil || failures != 1 || calls != 2 || !slices.Equal(handled, []string{"next"}) {
			t.Fatalf("Poll error = %v, failures = %d, calls = %d, handled = %v", err, failures, calls, handled)
		}
		if elapsed := time.Since(start); elapsed != 2*time.Second {
			t.Fatalf("next list after %v, want 2s including the observer", elapsed)
		}
	})
}

func TestPollBoundsWorkAndDeliversEachItemOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		started := make(chan int, 5)
		release := make(chan struct{})
		finished := make(chan int, 5)
		lists := 0
		result := make(chan error, 1)
		go func() {
			result <- batch.Poll(ctx, batch.Options[int]{
				Workers: 2, Interval: time.Second,
				List: func(context.Context) ([]int, error) {
					lists++
					if lists == 1 {
						return []int{11, 12, 13, 14}, nil
					}
					cancel()
					return nil, nil
				},
				Handle: func(_ context.Context, item int) {
					started <- item
					<-release
					finished <- item
				},
				ListFailed: func(_ context.Context, err error) { t.Errorf("list: %v", err) },
			})
		}()
		synctest.Wait()
		if len(started) != 2 || lists != 1 {
			t.Errorf("blocked handlers = %d, lists = %d, want 2 and 1", len(started), lists)
		}
		close(release)
		if err := <-result; err != nil {
			t.Fatal(err)
		}
		close(finished)
		var got []int
		for item := range finished {
			got = append(got, item)
		}
		slices.Sort(got)
		if !slices.Equal(got, []int{11, 12, 13, 14}) || lists != 2 {
			t.Fatalf("completed %v across %d lists", got, lists)
		}
	})
}

func TestPollJoinsCanceledHandlersWithoutDispatchingWaitingWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		release := make(chan struct{})
		done := make(chan error, 1)
		var started, finished []int
		go func() {
			done <- batch.Poll(ctx, batch.Options[int]{
				Workers: 1, Interval: time.Hour,
				List: func(input context.Context) ([]int, error) {
					if input != ctx {
						t.Error("list lost the caller context")
					}
					return []int{1, 2}, nil
				},
				Handle: func(call context.Context, item int) {
					if call != ctx {
						t.Error("handler lost the caller context")
					}
					started = append(started, item)
					<-call.Done()
					<-release
					finished = append(finished, item)
				},
				ListFailed: func(_ context.Context, err error) { t.Errorf("list: %v", err) },
			})
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()
		if len(done) != 0 || !slices.Equal(started, []int{1}) || len(finished) != 0 {
			t.Error("poller returned early or dispatched pending work")
		}
		close(release)
		if err := <-done; err != nil || !slices.Equal(finished, []int{1}) {
			t.Fatalf("Poll = %v, completed %v, want only the first item", err, finished)
		}
	})
}

func TestPollCancellationStopsIdleWaitAndPreventsInitialList(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		lists := 0
		settings := batch.Options[int]{
			Workers: 3, Interval: time.Hour,
			List: func(context.Context) ([]int, error) {
				lists++
				return nil, nil
			},
			Handle:     func(context.Context, int) { t.Error("unexpected item") },
			ListFailed: func(_ context.Context, err error) { t.Errorf("list: %v", err) },
		}
		start := time.Now()
		time.AfterFunc(time.Second, cancel)
		if err := batch.Poll(ctx, settings); err != nil {
			t.Fatal(err)
		}
		if err := batch.Poll(ctx, settings); err != nil {
			t.Fatal(err)
		}
		if lists != 1 || time.Since(start) != time.Second {
			t.Fatalf("listed %d times over %v", lists, time.Since(start))
		}
	})
}

func TestPollRejectsInvalidInputsBeforeCallingTheSource(t *testing.T) {
	t.Parallel()
	valid := batch.Options[int]{
		Interval: time.Second,
		Workers:  1,
		List: func(context.Context) ([]int, error) {
			t.Fatal("invalid options reached the source")
			return nil, nil
		},
		Handle:     func(context.Context, int) { t.Error("unexpected handler") },
		ListFailed: func(context.Context, error) { t.Error("unexpected failure observer") },
	}
	for name, change := range map[string]func(*batch.Options[int]){
		"no workers":  func(o *batch.Options[int]) { o.Workers = 0 },
		"no delay":    func(o *batch.Options[int]) { o.Interval = 0 },
		"no source":   func(o *batch.Options[int]) { o.List = nil },
		"no handler":  func(o *batch.Options[int]) { o.Handle = nil },
		"no observer": func(o *batch.Options[int]) { o.ListFailed = nil },
	} {
		t.Run(name, func(t *testing.T) {
			options := valid
			change(&options)
			if err := batch.Poll(t.Context(), options); !errors.Is(err, batch.ErrInvalidOptions) {
				t.Fatalf("Poll error = %v, want invalid options", err)
			}
		})
	}
}
