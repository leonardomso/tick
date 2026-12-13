package pool_test

import (
	"context"
	"math"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/pool"
)

// statsWant fails the test unless p has these counts of tasks that run, wait and have
// ended. wantStats compares the others too.
func statsWant(t *testing.T, p *pool.Pool, want pool.Stats) {
	t.Helper()
	got := p.Stats()
	if sum := int64(got.Running+got.Queued) + got.Completed + got.Failed + got.Dropped; got.Accepted != sum {
		t.Fatalf("%+v: the accepted tasks do not add up to %d", got, sum)
	}
	want.Accepted, want.Dropped, want.Refused = got.Accepted, got.Dropped, got.Refused
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestPoolStats(t *testing.T) {
	check.Bubble(t, "is zero for a new pool", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 2, Queue: 4})
		defer check.Shutdown(t, p)
		statsWant(t, p, pool.Stats{})
	})

	check.Bubble(t, "counts running and queued tasks", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 2, Queue: 3})
		release := make(chan struct{})
		block := func(context.Context) (int, error) { <-release; return 1, nil }
		for range 5 {
			p.Go(t.Context(), block)
		}
		synctest.Wait()
		statsWant(t, p, pool.Stats{Running: 2, Queued: 3})
		close(release)
		check.Shutdown(t, p)
		statsWant(t, p, pool.Stats{Completed: 5})
	})

	check.Bubble(t, "counts an error, a panic and Goexit as failed", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 8})
		var r check.Reports
		ctx := tick.WithHook(t.Context(), r.Hook())
		p.Go(ctx, check.Value(1))
		p.Go(ctx, check.Failure(check.ErrBoom))
		p.Go(ctx, check.Panicking("p"))
		p.Go(ctx, func(context.Context) (int, error) { runtime.Goexit(); return 0, nil })
		last := p.Go(ctx, check.Value(2))
		_, _ = last.Wait()
		check.Shutdown(t, p)
		statsWant(t, p, pool.Stats{Completed: 2, Failed: 3})
	})

	check.Bubble(t, "a task that was canceled while it ran failed", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		ctx, cancel := context.WithCancel(t.Context())
		task := p.Go(ctx, check.UntilCanceled)
		synctest.Wait()
		cancel()
		_, err := task.Wait()
		check.Is(t, err, context.Canceled)
		check.Shutdown(t, p)
		statsWant(t, p, pool.Stats{Failed: 1})
	})

	check.Bubble(t, "tasks that never started are in no count", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 4})
		release := make(chan struct{})
		p.Go(t.Context(), func(context.Context) (int, error) { <-release; return 1, nil })
		synctest.Wait()

		ctx, cancel := context.WithCancel(t.Context())
		queued := p.Go(ctx, check.Value(1)) // waits in the queue, and its context ends there
		synctest.Wait()
		cancel()
		close(release)
		_, err := queued.Wait()
		check.Is(t, err, tick.ErrNotStarted)

		done, stop := context.WithCancel(t.Context())
		stop()
		_, err = p.Go(done, check.Value(1)).Wait() // refused at once
		check.Is(t, err, tick.ErrNotStarted)

		check.Shutdown(t, p)
		_, err = p.Go(t.Context(), check.Value(1)).Wait() // refused: the pool is closed
		check.Is(t, err, pool.ErrClosed)
		_, err = p.TryGo(t.Context(), check.Value(1))
		check.Is(t, err, pool.ErrClosed)
		statsWant(t, p, pool.Stats{Completed: 1})
	})

	check.Bubble(t, "a task dropped by a Shutdown that ran out of time is not counted", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 2})
		p.Go(t.Context(), check.UntilCanceled)
		p.Go(t.Context(), check.Value(1))
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := p.Shutdown(ctx); err == nil {
			t.Fatal("Shutdown did not fail")
		}
		statsWant(t, p, pool.Stats{Failed: 1})
	})

	t.Run("a task that Wait has returned for is counted", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 4, Queue: 16})
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				for i := range 500 {
					_, _ = p.Go(t.Context(), func(context.Context) (int, error) {
						if i%2 == 0 {
							return 0, check.ErrBoom
						}
						return 1, nil
					}).Wait()
					// At least the tasks that this caller has seen end.
					if s := p.Stats(); s.Completed+s.Failed < int64(i+1) {
						t.Errorf("after %d tasks only %d are counted", i+1, s.Completed+s.Failed)
						return
					}
				}
			})
		}
		wg.Wait()
		check.Shutdown(t, p)
		statsWant(t, p, pool.Stats{Completed: 2000, Failed: 2000})
	})

	t.Run("a single caller finds its own task counted when Wait returns", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 3, Queue: 2})
		defer check.Shutdown(t, p)
		for i := range 2000 {
			_, _ = p.Go(t.Context(), check.Value(i)).Wait()
			// No other caller, so every earlier task and this one are counted.
			if s := p.Stats(); s.Completed != int64(i+1) {
				t.Fatalf("after %d tasks Completed is %d", i+1, s.Completed)
			}
		}
	})

	t.Run("Running is never negative and never above the workers", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 4, Queue: 8})
		stop := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					runtime.Gosched() // wasm has one thread and no preemption
				}
				if s := p.Stats(); s.Running < 0 || s.Running > 4 || s.Queued < 0 || s.Queued > 8 {
					t.Errorf("impossible stats %+v", s)
					return
				}
			}
		})
		for i := range 5000 {
			p.Go(t.Context(), func(context.Context) (int, error) {
				if i%3 == 0 {
					return 0, check.ErrBoom
				}
				return i, nil
			})
		}
		check.Shutdown(t, p)
		close(stop)
		wg.Wait()
		s := p.Stats()
		if s.Completed+s.Failed != 5000 || s.Running != 0 || s.Queued != 0 {
			t.Fatalf("got %+v", s)
		}
	})
}

func TestPoolStatsRace(t *testing.T) {
	check.Bubble(t, "mixes success, failure, panic, Goexit and cancel", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 5, Queue: 5})
		var r check.Reports
		hooked := tick.WithHook(t.Context(), r.Hook())
		timeout := func(context.Context) (int, error) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			return check.UntilCanceled(ctx)
		}
		bodies := []func(context.Context) (int, error){
			check.Value(1),
			check.Failure(check.ErrBoom),
			check.Panicking("p"),
			func(context.Context) (int, error) { runtime.Goexit(); return 0, nil },
			timeout,
		}
		const rounds = 20
		var wg sync.WaitGroup
		for _, f := range bodies {
			wg.Go(func() {
				for range rounds {
					_, _ = p.Go(hooked, f).Wait()
					_ = p.Stats()
				}
			})
		}
		wg.Wait()
		check.Shutdown(t, p)
		statsWant(t, p, pool.Stats{Completed: rounds, Failed: rounds * int64(len(bodies)-1)})
	})
}

func TestPoolFailureAllocations(t *testing.T) {
	p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
	defer check.Shutdown(t, p)
	ctx := context.Background()
	run := func(f func(context.Context) (int, error)) float64 {
		least := math.Inf(1)
		for range 10 { // the reports of earlier tests can allocate at the same time
			least = min(least, testing.AllocsPerRun(100, func() { _, _ = p.Go(ctx, f).Wait() }))
		}
		return least
	}
	const watch = 4 // to find an error that nobody reads
	if ok, failed := run(check.Value(1)), run(check.Failure(check.ErrBoom)); failed > ok+watch {
		t.Fatalf("a task that fails costs %v allocations, and one that succeeds %v", failed, ok)
	}
}

func TestPoolWithEndedContext(t *testing.T) {
	check.Bubble(t, "Go returns a task with the error, and TryGo the error", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 4})
		defer check.Shutdown(t, p)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := p.Go(ctx, check.Value(1)).Wait()
		check.Is(t, err, tick.ErrNotStarted)
		task, err := p.TryGo(ctx, check.Value(1))
		check.Is(t, err, tick.ErrNotStarted)
		check.Is(t, err, context.Canceled)
		if task != nil {
			t.Fatal("TryGo returned a task and an error")
		}
	})
}
