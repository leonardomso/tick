package combine_test

import (
	"context"
	"errors"
	"iter"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/batch"
	"github.com/leonardomso/tick/guard"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/pool"
	"github.com/leonardomso/tick/share"
)

// A context that was canceled by a panic has that panic as its cause. Work that
// stops because of it did not panic itself.
func TestPanicAsCause(t *testing.T) {
	stop := func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, context.Cause(ctx) }

	check.Bubble(t, "is not reported again by a pool", func(t *testing.T) {
		var r check.Reports
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		defer check.Shutdown(t, p)
		_, err := tick.Run(tick.WithHook(t.Context(), r.Hook()), 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("outer", func(ctx context.Context) (check.None, error) {
				p.Go(ctx, stop)
				synctest.Wait()
				panic("p")
			})
			return check.None{}, nil
		})
		check.PanicError(t, err, "outer", "p")
		synctest.Wait()
		if r.Count() != 0 {
			t.Fatalf("reported %d times, but Run returned it", r.Count())
		}
	})

	check.Bubble(t, "is a cancel for a nested group", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 2, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("outer", func(ctx context.Context) (check.None, error) {
				_, err := tick.RunAll(ctx, 2, func(_ context.Context, g *tick.Group) (check.None, error) {
					g.Go("a", stop)
					g.Go("b", stop)
					return check.None{}, nil
				})
				if n := strings.Count(err.Error(), "panicked"); n != 1 {
					t.Errorf("the nested group returned the cause %d times: %q", n, err)
				}
				check.Is(t, err, context.Canceled)
				return check.None{}, err
			})
			synctest.Wait()
			g.Go("bad", check.Panicking("p"))
			return check.None{}, nil
		})
		if strings.Count(err.Error(), "panicked") != 1 {
			t.Fatalf("got %q", err)
		}
	})
}

// A hook that panics in TaskEnd, after a task that panicked, makes two panics.
func TestPanicInTaskAndTaskEnd(t *testing.T) {
	setup := func(t *testing.T) (context.Context, *check.Reports) {
		r := &check.Reports{}
		hook := r.Hook()
		hook.TaskEnd = func(_ context.Context, _ tick.TaskInfo, err error) {
			if err != nil {
				panic("end")
			}
		}
		return tick.WithHook(t.Context(), hook), r
	}
	check.Bubble(t, "both are reported by a pool", func(t *testing.T) {
		ctx, r := setup(t)
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		p.Go(ctx, check.Panicking("p"))
		check.Shutdown(t, p)
		if r.Count() != 2 {
			t.Fatalf("%d reports, want 2", r.Count())
		}
	})
	check.Bubble(t, "both are returned by a group", func(t *testing.T) {
		ctx, r := setup(t)
		_, err := tick.Map(ctx, 1, "m", []int{1}, func(context.Context, int) (int, error) { panic("p") })
		check.PanicError(t, err, "m[0]", "p")
		if strings.Count(err.Error(), "panicked") != 2 || r.Count() != 0 {
			t.Fatalf("got %q and %d reports", err, r.Count())
		}
	})
	check.Bubble(t, "TaskEnd alone names the item", func(t *testing.T) {
		ctx, _ := setup(t)
		_, err := tick.Map(ctx, 1, "m", []int{1}, func(context.Context, int) (int, error) { return 0, check.ErrBoom })
		check.PanicError(t, err, "m[0]", "end")
	})
}

// twoPanics returns an error with two panics in it, as a nested group does.
func twoPanics(ctx context.Context) (int, error) {
	return tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (int, error) {
		g.Cleanup("close", func(context.Context) error { panic("second") })
		panic("first")
	})
}

func TestTwoPanicsInOneError(t *testing.T) {
	check.Bubble(t, "are both reported by a pool", func(t *testing.T) {
		var r check.Reports
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		p.Go(tick.WithHook(t.Context(), r.Hook()), twoPanics)
		check.Shutdown(t, p)
		if r.Count() != 2 {
			t.Fatalf("%d reports, want 2", r.Count())
		}
	})
	check.Bubble(t, "are both yielded or reported by a stream", func(t *testing.T) {
		items := func(yield func(int) bool) { _ = yield(0) && yield(1) }
		f := func(ctx context.Context, n int) (int, error) {
			if n == 0 {
				return 0, nil
			}
			return twoPanics(ctx)
		}
		for _, leave := range []bool{true, false} {
			var r check.Reports
			seen := 0
			for _, err := range tick.Stream(tick.WithHook(t.Context(), r.Hook()), 2, "s", iter.Seq[int](items), f) {
				synctest.Wait()
				if err != nil {
					seen = strings.Count(err.Error(), "panicked")
				} else if leave {
					break
				}
			}
			if seen+r.Count() != 2 {
				t.Fatalf("leave %v: %d yielded, %d reported, want 2 in all", leave, seen, r.Count())
			}
		}
	})
}

// ErrNotStarted tells a caller that it is safe to try again, so an error must
// not match it if some of the work ran.
func TestErrNotStartedOnlyIfNothingRan(t *testing.T) {
	check.Bubble(t, "Race", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		_, err := tick.Race(ctx, 1, "r", func(ctx context.Context) (int, error) {
			cancel()
			return check.UntilCanceled(ctx)
		}, check.Value(2))
		check.Is(t, err, context.Canceled)
		check.NotIs(t, err, tick.ErrNotStarted)

		_, err = tick.Race(ctx, 1, "r", check.Value(1), check.Value(2))
		check.Is(t, err, tick.ErrNotStarted)
	})

	check.Bubble(t, "Hedge with a limiter inside", func(t *testing.T) {
		limiter := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Hour, Burst: 1})
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		breaker := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: time.Hour})
		call := breaker.Wrap(guard.Hedge(time.Second, 2, limiter.Wrap(func(context.Context) (int, error) {
			time.Sleep(2 * time.Second)
			return 0, check.ErrBoom
		})))
		_, err := call(ctx)
		check.Is(t, err, check.ErrBoom)
		check.NotIs(t, err, tick.ErrNotStarted)
		_, err = call(ctx)
		check.Is(t, err, guard.ErrBreakerOpen) // the failure counted
	})

	check.Bubble(t, "Retry with a breaker inside", func(t *testing.T) {
		breaker := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: time.Hour})
		// RetryIf sees the error of each attempt as it is.
		policy := guard.RetryPolicy{
			Attempts: 3,
			Backoff:  tick.Backoff{Min: time.Second},
			RetryIf:  func(err error) bool { return !errors.Is(err, tick.ErrNotStarted) },
		}
		call := guard.Retry(policy, breaker.Wrap(check.Failure(check.ErrBoom)))
		_, err := call(t.Context())
		check.Is(t, err, guard.ErrBreakerOpen)
		check.NotIs(t, err, tick.ErrNotStarted)
		if !strings.Contains(err.Error(), guard.ErrBreakerOpen.Error()) {
			t.Fatalf("got %q", err)
		}
		_, err = call(t.Context()) // refused at the first attempt
		check.Is(t, err, tick.ErrNotStarted)
	})
}

func TestShutdownWithEndedContext(t *testing.T) {
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	check.Bubble(t, "is nil if nothing is left to do", func(t *testing.T) {
		for range 100 {
			p := pool.New("p", pool.Policy{Workers: 4, Queue: 4})
			_, err := p.Go(t.Context(), check.Value(1)).Wait()
			check.Nil(t, err)
			synctest.Wait()
			check.Nil(t, p.Shutdown(ended))
			b := batch.New("b", func(_ context.Context, n []int) ([]int, error) { return n, nil }, batch.Policy{MaxSize: 1, Limit: 1})
			check.Nil(t, b.Shutdown(ended))
		}
	})
	check.Bubble(t, "is an error if a task was cut", func(t *testing.T) {
		for _, ctx := range []context.Context{context.Background(), t.Context()} {
			p := pool.New("p", pool.Policy{Workers: 1, Queue: 4})
			p.Go(ctx, check.UntilCanceled)
			synctest.Wait()
			check.Is(t, p.Shutdown(ended), context.Canceled)
		}
	})
}

func TestEveryShutdownReportsACut(t *testing.T) {
	type shutdowner interface {
		Shutdown(ctx context.Context) error
	}
	cutTwice := func(t *testing.T, s shutdowner) {
		patient := make(chan error, 1)
		go func() { patient <- s.Shutdown(context.Background()) }()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		check.Is(t, s.Shutdown(ctx), context.DeadlineExceeded)
		if err := <-patient; err == nil {
			t.Error("a Shutdown that waited got nil, although another one cut work")
		}
		if err := s.Shutdown(context.Background()); err == nil {
			t.Error("a later Shutdown got nil")
		}
	}
	check.Bubble(t, "Pool", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		p.Go(t.Context(), check.UntilCanceled)
		synctest.Wait()
		cutTwice(t, p)
	})
	check.Bubble(t, "Batcher", func(t *testing.T) {
		b := batch.New("b", func(ctx context.Context, n []int) ([]int, error) { <-ctx.Done(); return n, ctx.Err() }, batch.Policy{MaxSize: 1, Limit: 1})
		go func() { _, _ = b.Do(t.Context(), 1) }()
		synctest.Wait()
		cutTwice(t, b)
	})
}

// A hook can call runtime.Goexit, for example with a failed assertion in a test.
func TestHookGoexit(t *testing.T) {
	// onEnd is a hook whose nth TaskEnd calls f.
	onEnd := func(n int64, f func()) *tick.Hook {
		var ends atomic.Int64
		return &tick.Hook{
			TaskEnd: func(context.Context, tick.TaskInfo, error) {
				if ends.Add(1) == n {
					f()
				}
			},
			Panicked: func(context.Context, *tick.PanicError) {},
		}
	}
	check.Bubble(t, "in TaskEnd fails a Map", func(t *testing.T) {
		ctx := tick.WithHook(t.Context(), onEnd(2, runtime.Goexit))
		got, err := tick.Map(ctx, 1, "m", []int{1, 2, 3}, func(_ context.Context, n int) (int, error) { return n, nil })
		check.Is(t, err, tick.ErrGoexit)
		if got != nil || !strings.Contains(err.Error(), "m[1]") {
			t.Fatalf("got %v and %v", got, err)
		}
	})
	check.Bubble(t, "in TaskEnd fails an Every", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(tick.WithHook(t.Context(), onEnd(2, runtime.Goexit)), time.Hour)
		defer cancel()
		_, err := tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			tick.Every(g, "e", time.Second, tick.RestartPolicy{}, func(context.Context) error { return nil })
			return check.None{}, nil
		})
		check.Is(t, err, tick.ErrGoexit)
	})
	check.Bubble(t, "in TaskEnd keeps the error of the task", func(t *testing.T) {
		ctx := tick.WithHook(t.Context(), onEnd(1, runtime.Goexit))
		_, err := tick.Race(ctx, 1, "r", check.Failure(check.ErrBoom))
		check.Is(t, err, check.ErrBoom)
		check.Is(t, err, tick.ErrGoexit)
	})
	check.Bubble(t, "in Panicked still ends the task", func(t *testing.T) {
		ctx := tick.WithHook(t.Context(), &tick.Hook{Panicked: func(context.Context, *tick.PanicError) { runtime.Goexit() }})
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		defer check.Shutdown(t, p)
		_, err := p.Go(ctx, check.Panicking("p")).Wait()
		check.PanicError(t, err, "p", "p")

		s := share.New("s", func(context.Context, int) (int, error) { panic("s") })
		for range 2 { // the first call must not stay in the map
			_, err = s.Do(ctx, 1)
			check.PanicError(t, err, "s", "s")
		}

		b := batch.New("b", func(context.Context, []int) ([]int, error) { panic("b") }, batch.Policy{MaxSize: 1, Limit: 1})
		defer check.Shutdown(t, b)
		_, err = b.Do(ctx, 1)
		check.PanicError(t, err, "b", "b")
	})
	check.Bubble(t, "a panic in TaskEnd does not undo ErrStop", func(t *testing.T) {
		calls := 0
		ctx := tick.WithHook(t.Context(), onEnd(1, func() { panic("end") }))
		_, err := tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			tick.Loop(g, "l", tick.RestartPolicy{MaxPanics: 1}, func(context.Context) error { calls++; return tick.ErrStop })
			return check.None{}, nil
		})
		check.Nil(t, err)
		if calls != 1 {
			t.Fatalf("%d calls after ErrStop", calls-1)
		}
	})
}
