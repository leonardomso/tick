package tick_test

import (
	"context"
	"errors"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
)

// ErrNotStarted tells a caller that it is safe to try again, so an error must
// not match it if some of the work ran.
func TestErrNotStartedOnlyIfNothingRan(t *testing.T) {
	bubble(t, "Race", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		_, err := tick.Race(ctx, 1, "r", func(ctx context.Context) (int, error) {
			cancel()
			return untilCanceled(ctx)
		}, value(2))
		wantIs(t, err, context.Canceled)
		wantNotIs(t, err, tick.ErrNotStarted)

		_, err = tick.Race(ctx, 1, "r", value(1), value(2))
		wantIs(t, err, tick.ErrNotStarted)
	})

	bubble(t, "Hedge with a limiter inside", func(t *testing.T) {
		limiter := tick.NewRateLimiter(1, time.Hour, 1)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		breaker := tick.NewBreaker(tick.BreakerPolicy{Failures: 1, Cooldown: time.Hour})
		call := breaker.Wrap(tick.Hedge(time.Second, 2, limiter.Wrap(func(context.Context) (int, error) {
			time.Sleep(2 * time.Second)
			return 0, errBoom
		})))
		_, err := call(ctx)
		wantIs(t, err, errBoom)
		wantNotIs(t, err, tick.ErrNotStarted)
		_, err = call(ctx)
		wantIs(t, err, tick.ErrBreakerOpen) // the failure counted
	})

	bubble(t, "Retry with a breaker inside", func(t *testing.T) {
		breaker := tick.NewBreaker(tick.BreakerPolicy{Failures: 1, Cooldown: time.Hour})
		// RetryIf sees the error of each attempt as it is.
		policy := tick.RetryPolicy{Attempts: 3, RetryIf: func(err error) bool { return !errors.Is(err, tick.ErrNotStarted) }}
		call := tick.Retry(policy, breaker.Wrap(failure(errBoom)))
		_, err := call(t.Context())
		wantIs(t, err, tick.ErrBreakerOpen)
		wantNotIs(t, err, tick.ErrNotStarted)
		if !strings.Contains(err.Error(), tick.ErrBreakerOpen.Error()) {
			t.Fatalf("got %q", err)
		}
		_, err = call(t.Context()) // refused at the first attempt
		wantIs(t, err, tick.ErrNotStarted)
	})
}

func TestHookInsideBatch(t *testing.T) {
	bubble(t, "sees nested tasks", func(t *testing.T) {
		var inner atomic.Int64
		hook := &tick.Hook{TaskEnd: func(_ context.Context, task tick.TaskInfo, _ error) {
			if task.Name == "inner" {
				inner.Add(1)
			}
		}}
		b := tick.NewBatcher("b", func(ctx context.Context, items []int) ([]int, error) {
			return tick.Map(ctx, 1, "inner", items, func(_ context.Context, n int) (int, error) { return n, nil })
		}, 1, 0, 1)
		defer shutdown(t, b)
		_, err := b.Do(tick.WithHook(t.Context(), hook), 1)
		wantNil(t, err)
		if inner.Load() != 1 {
			t.Fatalf("saw %d tasks", inner.Load())
		}
	})
}

func TestBackoffBounds(t *testing.T) {
	waits := func(t *testing.T, b tick.Backoff) map[time.Duration]bool {
		seen := map[time.Duration]bool{}
		for range 50 {
			start := time.Now()
			_, err := tick.Retry(tick.RetryPolicy{Attempts: 2, Backoff: b}, failure(errBoom))(t.Context())
			wantIs(t, err, errBoom)
			seen[time.Since(start)] = true
		}
		return seen
	}
	bubble(t, "waits are random", func(t *testing.T) {
		if n := len(waits(t, tick.Backoff{Min: time.Second})); n < 10 {
			t.Fatalf("%d different waits in 50", n)
		}
	})
	bubble(t, "a Max below Min holds", func(t *testing.T) {
		for d := range waits(t, tick.Backoff{Min: time.Hour, Max: time.Second}) {
			if d > time.Second {
				t.Fatalf("waited %v", d)
			}
		}
	})
}

func TestHedgeHugeAttempts(t *testing.T) {
	bubble(t, "costs nothing and does not hang", func(t *testing.T) {
		_, err := tick.Hedge(time.Hour, math.MaxInt, failure(errBoom))(t.Context())
		wantIs(t, err, errBoom)
	})
}

func TestGoexitWithPanicInTaskEnd(t *testing.T) {
	ctxWith := func(t *testing.T) context.Context {
		return tick.WithHook(t.Context(), &tick.Hook{TaskEnd: func(context.Context, tick.TaskInfo, error) { panic("end") }})
	}
	bubble(t, "Map returns both, with the index", func(t *testing.T) {
		_, err := tick.Map(ctxWith(t), 1, "m", []int{1}, func(context.Context, int) (int, error) { runtime.Goexit(); return 0, nil })
		wantIs(t, err, tick.ErrGoexit)
		wantPanicError(t, err, "m[0]", "end")
		if !strings.Contains(err.Error(), `runtime.Goexit: "m[0]"`) {
			t.Fatalf("got %q", err)
		}
	})
	bubble(t, "Loop returns both", func(t *testing.T) {
		_, err := tick.RunAll(ctxWith(t), 1, func(g *tick.Group) (none, error) {
			tick.Loop(g, "l", tick.RestartPolicy{MaxPanics: 5}, func(context.Context) error { runtime.Goexit(); return nil })
			return none{}, nil
		})
		wantPanicError(t, err, "l", "end")
		if n := strings.Count(err.Error(), tick.ErrGoexit.Error()); n != 1 {
			t.Fatalf("Goexit is in the error %d times: %q", n, err)
		}
	})
}

func TestShareCycle(t *testing.T) {
	// next maps a key to the key that its call asks for.
	build := func(next map[int]int) *tick.Share[int, int] {
		var s *tick.Share[int, int]
		s = tick.NewShare("s", func(ctx context.Context, key int) (int, error) {
			time.Sleep(time.Second)
			if n, ok := next[key]; ok {
				return s.Do(ctx, n)
			}
			return key, nil
		})
		return s
	}
	bubble(t, "a key that needs itself", func(t *testing.T) {
		_, err := build(map[int]int{1: 1}).Do(t.Context(), 1)
		wantIs(t, err, tick.ErrShareCycle)
	})
	bubble(t, "two keys that need each other, started apart", func(t *testing.T) {
		s := build(map[int]int{1: 2, 2: 1})
		errs := make(chan error, 2)
		for key := 1; key <= 2; key++ {
			go func() { _, err := s.Do(t.Context(), key); errs <- err }()
		}
		for range 2 {
			wantIs(t, <-errs, tick.ErrShareCycle)
		}
	})
	bubble(t, "through a second Share", func(t *testing.T) {
		var a, b *tick.Share[int, int]
		a = tick.NewShare("a", func(ctx context.Context, key int) (int, error) { return b.Do(ctx, key) })
		b = tick.NewShare("b", func(ctx context.Context, key int) (int, error) { return a.Do(ctx, key) })
		_, err := a.Do(t.Context(), 1)
		wantIs(t, err, tick.ErrShareCycle)
	})
	bubble(t, "a chain and a diamond are fine", func(t *testing.T) {
		s := build(map[int]int{1: 3, 2: 3, 3: 4})
		got, err := tick.Map(t.Context(), 4, "m", []int{1, 2, 3, 1}, s.Do)
		wantNil(t, err)
		for _, v := range got {
			if v != 4 {
				t.Fatalf("got %v", got)
			}
		}
	})
}

func TestShutdownWithEndedContext(t *testing.T) {
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	bubble(t, "is nil if nothing is left to do", func(t *testing.T) {
		for range 100 {
			p := tick.NewPool("p", 4, 4)
			_, err := p.Go(t.Context(), value(1)).Wait()
			wantNil(t, err)
			synctest.Wait()
			wantNil(t, p.Shutdown(ended))
			b := tick.NewBatcher("b", func(_ context.Context, n []int) ([]int, error) { return n, nil }, 1, 0, 1)
			wantNil(t, b.Shutdown(ended))
		}
	})
	bubble(t, "is an error if a task was cut", func(t *testing.T) {
		for _, ctx := range []context.Context{context.Background(), t.Context()} {
			p := tick.NewPool("p", 1, 4)
			p.Go(ctx, untilCanceled)
			synctest.Wait()
			wantIs(t, p.Shutdown(ended), context.Canceled)
		}
	})
}

func TestRetryErrorKeepsWhatItHides(t *testing.T) {
	// boom fails the first call, and gives every later one to next.
	boom := func(next func(context.Context) (int, error)) func(context.Context) (int, error) {
		calls := 0
		return func(ctx context.Context) (int, error) {
			if calls++; calls == 1 {
				return 0, errBoom
			}
			return next(ctx)
		}
	}
	bubble(t, "a panic beside a task that never ran is reported", func(t *testing.T) {
		var panics atomic.Int64
		ctx := tick.WithHook(t.Context(), &tick.Hook{Panicked: func(context.Context, *tick.PanicError) { panics.Add(1) }})
		p := tick.NewPool("p", 1, 1)
		defer shutdown(t, p)
		_, err := p.Go(ctx, tick.Retry(tick.RetryPolicy{Attempts: 2}, boom(func(context.Context) (int, error) {
			_, bug := tick.Run(context.Background(), 1, func(*tick.Group) (int, error) { panic("bug") })
			return 0, errors.Join(tick.ErrNotStarted, bug)
		}))).Wait()
		wantPanicError(t, err, "Run", "bug")
		wantNotIs(t, err, tick.ErrNotStarted)
		if panics.Load() != 1 {
			t.Fatalf("%d reports, want 1", panics.Load())
		}
	})
	bubble(t, "a cancel during the wait after a refusal", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		policy := tick.RetryPolicy{Attempts: 9, Backoff: tick.Backoff{Min: 2 * time.Second, Max: 2 * time.Second}}
		_, err := tick.Retry(policy, boom(func(context.Context) (int, error) { return 0, tick.ErrNotStarted }))(ctx)
		wantIs(t, err, context.DeadlineExceeded)
		wantNotIs(t, err, tick.ErrNotStarted)
	})
}

func TestRaceDecidesOnce(t *testing.T) {
	// stubborn succeeds, but only after another task has decided the race.
	stubborn := func(ctx context.Context) (int, error) { <-ctx.Done(); return 2, nil }
	bubble(t, "a success after the first one is dropped", func(t *testing.T) {
		got, err := tick.Race(t.Context(), 2, "r", stubborn, func(context.Context) (int, error) { time.Sleep(time.Second); return 1, nil })
		wantNil(t, err)
		if got != 1 {
			t.Fatalf("got %d, want 1", got)
		}
	})
	bubble(t, "a success after a panic is dropped", func(t *testing.T) {
		_, err := tick.Race(t.Context(), 2, "r", stubborn, func(context.Context) (int, error) { time.Sleep(time.Second); panic("p") })
		wantPanicError(t, err, "r[1]", "p")
	})
}

func TestShareGraph(t *testing.T) {
	bubble(t, "a wait that was given up is no longer in it", func(t *testing.T) {
		var s *tick.Share[string, string]
		s = tick.NewShare("s", func(ctx context.Context, key string) (string, error) {
			if key == "a" {
				short, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
				_, err := s.Do(short, "b")
				wantIs(t, err, context.DeadlineExceeded)
				time.Sleep(time.Hour)
				return key, nil
			}
			time.Sleep(time.Minute)
			return s.Do(ctx, "a")
		})
		got, err := tick.Map(t.Context(), 2, "m", []string{"a", "b"}, s.Do)
		wantNil(t, err)
		if got[1] != "a" {
			t.Fatalf("got %q", got)
		}
	})
	bubble(t, "many paths to one call cost little", func(t *testing.T) {
		const levels = 40 // 2^40 paths
		type key struct{ level, side int }
		var s *tick.Share[key, int]
		s = tick.NewShare("s", func(ctx context.Context, k key) (int, error) {
			if k.level == levels {
				time.Sleep(time.Hour)
				return 1, nil
			}
			next := k.level + 1
			got, err := tick.Map(ctx, 2, "m", []key{{next, 0}, {next, 1}}, s.Do)
			if err != nil {
				return 0, err
			}
			return got[0], nil
		})
		go func() { _, _ = s.Do(t.Context(), key{}) }()
		synctest.Wait()
		// This one joins a call that already waits for all the others.
		_, err := s.Do(t.Context(), key{-1, 0})
		wantNil(t, err)
	})
}

func TestBatcherShutdownCutsOneBatch(t *testing.T) {
	bubble(t, "is an error", func(t *testing.T) {
		b := tick.NewBatcher("b", func(ctx context.Context, n []int) ([]int, error) { <-ctx.Done(); return n, nil }, 1, 0, 1)
		go func() { _, _ = b.Do(t.Context(), 1) }()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		wantIs(t, b.Shutdown(ctx), context.DeadlineExceeded)
	})
}

func TestLoopCanceledDuringBackoff(t *testing.T) {
	bubble(t, "does not return the panic that it has reported", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(tick.WithHook(t.Context(), &tick.Hook{Panicked: func(context.Context, *tick.PanicError) {}}), time.Second)
		defer cancel()
		_, err := tick.Run(ctx, 1, func(g *tick.Group) (none, error) {
			tick.Loop(g, "l", tick.RestartPolicy{MaxPanics: 5, Backoff: tick.Backoff{Min: time.Hour}}, func(context.Context) error { panic("p") })
			return none{}, nil
		})
		wantNil(t, err)
	})
}

func TestStreamAfterTheReaderLeft(t *testing.T) {
	bubble(t, "takes no further item", func(t *testing.T) {
		taken := 0
		items := func(yield func(int) bool) {
			for yield(taken) {
				taken++
			}
		}
		for _, err := range tick.Stream(t.Context(), 1, "s", items, func(_ context.Context, n int) (int, error) { return n, nil }) {
			wantNil(t, err)
			synctest.Wait() // item 1 has taken the only place
			break
		}
		if taken != 1 {
			t.Fatalf("items gave %d more after item 1", taken-1)
		}
	})
	bubble(t, "does not report a panic that canceled the context", func(t *testing.T) {
		var panics atomic.Int64
		base := tick.WithHook(t.Context(), &tick.Hook{Panicked: func(context.Context, *tick.PanicError) { panics.Add(1) }})
		ctx, cancel := context.WithCancelCause(base)
		defer cancel(nil)
		_, bug := tick.Run(t.Context(), 1, func(*tick.Group) (int, error) { panic("elsewhere") })
		f := func(ctx context.Context, n int) (int, error) {
			if n == 0 {
				return 0, nil
			}
			<-ctx.Done()
			return 0, context.Cause(ctx)
		}
		for _, err := range tick.Stream(ctx, 2, "s", slices.Values([]int{0, 1, 2}), f) {
			wantNil(t, err)
			synctest.Wait()
			cancel(bug)
			break
		}
		if panics.Load() != 0 {
			t.Fatalf("%d reports, want none", panics.Load())
		}
	})
}

func TestEveryShutdownReportsACut(t *testing.T) {
	type shutdowner interface{ Shutdown(context.Context) error }
	check := func(t *testing.T, s shutdowner) {
		patient := make(chan error, 1)
		go func() { patient <- s.Shutdown(context.Background()) }()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		wantIs(t, s.Shutdown(ctx), context.DeadlineExceeded)
		if err := <-patient; err == nil {
			t.Error("a Shutdown that waited got nil, although another one cut work")
		}
		if err := s.Shutdown(context.Background()); err == nil {
			t.Error("a later Shutdown got nil")
		}
	}
	bubble(t, "Pool", func(t *testing.T) {
		p := tick.NewPool("p", 1, 1)
		p.Go(t.Context(), untilCanceled)
		synctest.Wait()
		check(t, p)
	})
	bubble(t, "Batcher", func(t *testing.T) {
		b := tick.NewBatcher("b", func(ctx context.Context, n []int) ([]int, error) { <-ctx.Done(); return n, nil }, 1, 0, 1)
		go func() { _, _ = b.Do(t.Context(), 1) }()
		synctest.Wait()
		check(t, b)
	})
}

func TestMapWithEndedContext(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(errBoom)
	f := func(context.Context, int) (int, error) { t.Error("ran"); return 0, nil }
	bubble(t, "says that nothing ran", func(t *testing.T) {
		_, err := tick.Map(ctx, 2, "m", []int{1, 2}, f)
		wantIs(t, err, tick.ErrNotStarted)
		wantIs(t, err, context.Canceled)
		wantIs(t, err, errBoom)
	})
	bubble(t, "is fine without items", func(t *testing.T) {
		_, err := tick.Map(ctx, 2, "m", nil, f)
		wantNil(t, err)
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
	bubble(t, "in TaskEnd fails a Map", func(t *testing.T) {
		ctx := tick.WithHook(t.Context(), onEnd(2, runtime.Goexit))
		got, err := tick.Map(ctx, 1, "m", []int{1, 2, 3}, func(_ context.Context, n int) (int, error) { return n, nil })
		wantIs(t, err, tick.ErrGoexit)
		if got != nil || !strings.Contains(err.Error(), "m[1]") {
			t.Fatalf("got %v and %v", got, err)
		}
	})
	bubble(t, "in TaskEnd fails an Every", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(tick.WithHook(t.Context(), onEnd(2, runtime.Goexit)), time.Hour)
		defer cancel()
		_, err := tick.Run(ctx, 1, func(g *tick.Group) (none, error) {
			tick.Every(g, "e", time.Second, tick.RestartPolicy{}, func(context.Context) error { return nil })
			return none{}, nil
		})
		wantIs(t, err, tick.ErrGoexit)
	})
	bubble(t, "in TaskEnd keeps the error of the task", func(t *testing.T) {
		ctx := tick.WithHook(t.Context(), onEnd(1, runtime.Goexit))
		_, err := tick.Race(ctx, 1, "r", failure(errBoom))
		wantIs(t, err, errBoom)
		wantIs(t, err, tick.ErrGoexit)
	})
	bubble(t, "in Panicked still ends the task", func(t *testing.T) {
		ctx := tick.WithHook(t.Context(), &tick.Hook{Panicked: func(context.Context, *tick.PanicError) { runtime.Goexit() }})
		p := tick.NewPool("p", 1, 1)
		defer shutdown(t, p)
		_, err := p.Go(ctx, panicking("p")).Wait()
		wantPanicError(t, err, "p", "p")

		s := tick.NewShare("s", func(context.Context, int) (int, error) { panic("s") })
		for range 2 { // the first call must not stay in the map
			_, err = s.Do(ctx, 1)
			wantPanicError(t, err, "s", "s")
		}

		b := tick.NewBatcher("b", func(context.Context, []int) ([]int, error) { panic("b") }, 1, 0, 1)
		defer shutdown(t, b)
		_, err = b.Do(ctx, 1)
		wantPanicError(t, err, "b", "b")
	})
	bubble(t, "a panic in TaskEnd does not undo ErrStop", func(t *testing.T) {
		calls := 0
		ctx := tick.WithHook(t.Context(), onEnd(1, func() { panic("end") }))
		_, err := tick.Run(ctx, 1, func(g *tick.Group) (none, error) {
			tick.Loop(g, "l", tick.RestartPolicy{MaxPanics: 1}, func(context.Context) error { calls++; return tick.ErrStop })
			return none{}, nil
		})
		wantNil(t, err)
		if calls != 1 {
			t.Fatalf("%d calls after ErrStop", calls-1)
		}
	})
}

func TestRacePanicBesideARefusal(t *testing.T) {
	bubble(t, "does not match ErrNotStarted", func(t *testing.T) {
		hook := &tick.Hook{TaskEnd: func(_ context.Context, _ tick.TaskInfo, err error) {
			if errors.Is(err, tick.ErrNotStarted) {
				panic("hook")
			}
		}}
		_, err := tick.Race(tick.WithHook(t.Context(), hook), 2, "r", untilCanceled, func(context.Context) (int, error) {
			synctest.Wait()
			return 0, tick.ErrNotStarted
		})
		wantPanicError(t, err, "r[1]", "hook")
		wantNotIs(t, err, tick.ErrNotStarted)
	})
}

func TestGoexitInPanickedKeepsTheOtherPanics(t *testing.T) {
	bubble(t, "each one is reported", func(t *testing.T) {
		var seen atomic.Int64
		ctx := tick.WithHook(t.Context(), &tick.Hook{Panicked: func(context.Context, *tick.PanicError) {
			seen.Add(1)
			runtime.Goexit()
		}})
		f := func(ctx context.Context, n int) (int, error) {
			if n == 0 {
				return 0, nil
			}
			<-ctx.Done()
			panic(n)
		}
		done := make(chan struct{})
		go func() { // Panicked ends the goroutine of the reader
			defer close(done)
			for _, err := range tick.Stream(ctx, 4, "s", slices.Values([]int{0, 1, 2, 3}), f) {
				wantNil(t, err)
				synctest.Wait()
				break
			}
		}()
		<-done
		if seen.Load() != 3 {
			t.Fatalf("%d of 3 panics reached the hook", seen.Load())
		}
	})
}
