package tick_test

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
)

func statsWant(t *testing.T, p *tick.Pool, want tick.PoolStats) {
	t.Helper()
	if got := p.Stats(); got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestPoolStats(t *testing.T) {
	bubble(t, "is zero for a new pool", func(t *testing.T) {
		p := tick.NewPool("p", 2, 4)
		defer shutdown(t, p)
		statsWant(t, p, tick.PoolStats{})
	})

	bubble(t, "counts running and queued tasks", func(t *testing.T) {
		p := tick.NewPool("p", 2, 3)
		release := make(chan struct{})
		block := func(context.Context) (int, error) { <-release; return 1, nil }
		for range 5 {
			p.Go(t.Context(), block)
		}
		synctest.Wait()
		statsWant(t, p, tick.PoolStats{Running: 2, Queued: 3})
		close(release)
		shutdown(t, p)
		statsWant(t, p, tick.PoolStats{Completed: 5})
	})

	bubble(t, "counts an error, a panic and Goexit as failed", func(t *testing.T) {
		p := tick.NewPool("p", 1, 8)
		var r reports
		ctx := tick.WithHook(t.Context(), r.hook())
		p.Go(ctx, value(1))
		p.Go(ctx, failure(errBoom))
		p.Go(ctx, panicking("p"))
		p.Go(ctx, func(context.Context) (int, error) { runtime.Goexit(); return 0, nil })
		last := p.Go(ctx, value(2))
		_, _ = last.Wait()
		shutdown(t, p)
		statsWant(t, p, tick.PoolStats{Completed: 2, Failed: 3})
	})

	bubble(t, "a task that was canceled while it ran failed", func(t *testing.T) {
		p := tick.NewPool("p", 1, 1)
		ctx, cancel := context.WithCancel(t.Context())
		task := p.Go(ctx, untilCanceled)
		synctest.Wait()
		cancel()
		_, err := task.Wait()
		wantIs(t, err, context.Canceled)
		shutdown(t, p)
		statsWant(t, p, tick.PoolStats{Failed: 1})
	})

	bubble(t, "tasks that never started are in no count", func(t *testing.T) {
		p := tick.NewPool("p", 1, 4)
		release := make(chan struct{})
		p.Go(t.Context(), func(context.Context) (int, error) { <-release; return 1, nil })
		synctest.Wait()

		ctx, cancel := context.WithCancel(t.Context())
		queued := p.Go(ctx, value(1)) // waits in the queue, and its context ends there
		synctest.Wait()
		cancel()
		close(release)
		_, err := queued.Wait()
		wantIs(t, err, tick.ErrNotStarted)

		done, stop := context.WithCancel(t.Context())
		stop()
		_, err = p.Go(done, value(1)).Wait() // refused at once
		wantIs(t, err, tick.ErrNotStarted)

		shutdown(t, p)
		_, err = p.Go(t.Context(), value(1)).Wait() // refused: the pool is closed
		wantIs(t, err, tick.ErrPoolClosed)
		_, err = p.TryGo(t.Context(), value(1))
		wantIs(t, err, tick.ErrPoolClosed)
		statsWant(t, p, tick.PoolStats{Completed: 1})
	})

	bubble(t, "a task dropped by a Shutdown that ran out of time is not counted", func(t *testing.T) {
		p := tick.NewPool("p", 1, 2)
		p.Go(t.Context(), untilCanceled)
		p.Go(t.Context(), value(1))
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := p.Shutdown(ctx); err == nil {
			t.Fatal("Shutdown did not fail")
		}
		statsWant(t, p, tick.PoolStats{Failed: 1})
	})

	t.Run("a task that Wait has returned for is counted", func(t *testing.T) {
		p := tick.NewPool("p", 4, 16)
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				for i := range 500 {
					_, _ = p.Go(t.Context(), func(context.Context) (int, error) {
						if i%2 == 0 {
							return 0, errBoom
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
		shutdown(t, p)
		statsWant(t, p, tick.PoolStats{Completed: 2000, Failed: 2000})
	})

	t.Run("a single caller finds its own task counted when Wait returns", func(t *testing.T) {
		p := tick.NewPool("p", 3, 2)
		defer shutdown(t, p)
		for i := range 2000 {
			_, _ = p.Go(t.Context(), value(i)).Wait()
			// No other caller, so every earlier task and this one are counted.
			if s := p.Stats(); s.Completed != int64(i+1) {
				t.Fatalf("after %d tasks Completed is %d", i+1, s.Completed)
			}
		}
	})

	t.Run("Running is never negative and never above the workers", func(t *testing.T) {
		p := tick.NewPool("p", 4, 8)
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
					return 0, errBoom
				}
				return i, nil
			})
		}
		shutdown(t, p)
		close(stop)
		wg.Wait()
		s := p.Stats()
		if s.Completed+s.Failed != 5000 || s.Running != 0 || s.Queued != 0 {
			t.Fatalf("got %+v", s)
		}
	})
}

func TestPoolStatsRace(t *testing.T) {
	bubble(t, "mixes success, failure, panic, Goexit and cancel", func(t *testing.T) {
		p := tick.NewPool("p", 5, 5)
		var r reports
		hooked := tick.WithHook(t.Context(), r.hook())
		timeout := func(context.Context) (int, error) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			return untilCanceled(ctx)
		}
		bodies := []func(context.Context) (int, error){
			value(1),
			failure(errBoom),
			panicking("p"),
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
		shutdown(t, p)
		statsWant(t, p, tick.PoolStats{Completed: rounds, Failed: rounds * int64(len(bodies)-1)})
	})
}

func TestPoolFailureAllocations(t *testing.T) {
	p := tick.NewPool("p", 1, 1)
	defer shutdown(t, p)
	ctx := context.Background()
	run := func(f func(context.Context) (int, error)) float64 {
		return testing.AllocsPerRun(200, func() { _, _ = p.Go(ctx, f).Wait() })
	}
	if ok, failed := run(value(1)), run(failure(errBoom)); failed > ok+1 {
		t.Fatalf("a task that fails costs %v allocations, and one that succeeds %v", failed, ok)
	}
}

func TestPoolWithEndedContext(t *testing.T) {
	bubble(t, "Go returns a task with the error, and TryGo the error", func(t *testing.T) {
		p := tick.NewPool("p", 1, 4)
		defer shutdown(t, p)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := p.Go(ctx, value(1)).Wait()
		wantIs(t, err, tick.ErrNotStarted)
		task, err := p.TryGo(ctx, value(1))
		wantIs(t, err, tick.ErrNotStarted)
		wantIs(t, err, context.Canceled)
		if task != nil {
			t.Fatal("TryGo returned a task and an error")
		}
	})
}
