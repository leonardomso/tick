package guard_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/guard"
	"github.com/leonardomso/tick/internal/check"
)

// hedgeCalls returns a task that behaves as script says for the nth call,
// counted from 0, and the counter of calls. A call that has no entry blocks
// until it is canceled.
func hedgeCalls(script ...func(context.Context) (int, error)) (func(context.Context) (int, error), *atomic.Int32) {
	var calls atomic.Int32
	return func(ctx context.Context) (int, error) {
		n := int(calls.Add(1)) - 1
		if n < len(script) {
			return script[n](ctx)
		}
		return check.UntilCanceled(ctx)
	}, &calls
}

func hedgeAfter(d time.Duration, v int, err error) func(context.Context) (int, error) {
	return func(ctx context.Context) (int, error) {
		select {
		case <-time.After(d):
			return v, err
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

func TestHedge(t *testing.T) {
	check.Bubble(t, "an answer before the delay starts no other copy", func(t *testing.T) {
		f, calls := hedgeCalls(hedgeAfter(time.Second, 1, nil))
		start := time.Now()
		got, err := guard.Hedge(time.Minute, 3, f)(context.Background())
		check.Nil(t, err)
		if got != 1 || calls.Load() != 1 {
			t.Fatalf("got %d from %d calls, want 1 from 1", got, calls.Load())
		}
		check.Elapsed(t, start, time.Second)
	})

	check.Bubble(t, "a copy starts each time the delay passes", func(t *testing.T) {
		var mu sync.Mutex
		var starts []time.Duration
		begin := time.Now()
		f := func(ctx context.Context) (int, error) {
			mu.Lock()
			starts = append(starts, time.Since(begin))
			n := len(starts)
			mu.Unlock()
			if n == 3 {
				return 3, nil
			}
			return check.UntilCanceled(ctx)
		}
		got, err := guard.Hedge(10*time.Second, 5, f)(context.Background())
		check.Nil(t, err)
		if got != 3 || fmt.Sprint(starts) != "[0s 10s 20s]" {
			t.Fatalf("got %d, starts %v", got, starts)
		}
		check.Elapsed(t, begin, 20*time.Second)
	})

	check.Bubble(t, "the first success wins, and the others are canceled and awaited", func(t *testing.T) {
		var ended atomic.Int32
		f, _ := hedgeCalls(
			func(ctx context.Context) (int, error) { defer ended.Add(1); return check.UntilCanceled(ctx) },
			func(ctx context.Context) (int, error) { defer ended.Add(1); return check.UntilCanceled(ctx) },
			func(_ context.Context) (int, error) { defer ended.Add(1); return 7, nil },
		)
		got, err := guard.Hedge(time.Second, 3, f)(context.Background())
		check.Nil(t, err)
		if got != 7 || ended.Load() != 3 {
			t.Fatalf("got %d with %d ended, want 7 with 3", got, ended.Load())
		}
	})

	check.Bubble(t, "attempts is the most calls, the first included", func(t *testing.T) {
		f, calls := hedgeCalls(
			hedgeAfter(time.Hour, 0, check.ErrBoom), hedgeAfter(time.Hour, 0, check.ErrBoom), hedgeAfter(time.Hour, 0, check.ErrBoom))
		_, err := guard.Hedge(time.Second, 2, f)(context.Background())
		check.Is(t, err, check.ErrBoom)
		if calls.Load() != 2 {
			t.Fatalf("%d calls, want 2", calls.Load())
		}
	})

	check.Bubble(t, "a single attempt is a plain call", func(t *testing.T) {
		f, calls := hedgeCalls(hedgeAfter(time.Hour, 5, nil))
		got, err := guard.Hedge(time.Second, 1, f)(context.Background())
		check.Nil(t, err)
		if got != 5 || calls.Load() != 1 {
			t.Fatalf("got %d from %d calls", got, calls.Load())
		}
	})

	check.Bubble(t, "a failure starts no new copy", func(t *testing.T) {
		f, calls := hedgeCalls(check.Failure(check.ErrBoom))
		start := time.Now()
		_, err := guard.Hedge(time.Second, 3, f)(context.Background())
		if err != check.ErrBoom {
			t.Fatalf("got %v, want the error itself", err)
		}
		if calls.Load() != 1 {
			t.Fatalf("%d calls, want 1", calls.Load())
		}
		check.Elapsed(t, start, 0)
	})

	check.Bubble(t, "a failure waits for the copies that run, and a success of one wins", func(t *testing.T) {
		f, _ := hedgeCalls(hedgeAfter(15*time.Second, 0, check.ErrBoom), hedgeAfter(20*time.Second, 2, nil))
		start := time.Now()
		got, err := guard.Hedge(10*time.Second, 3, f)(context.Background())
		check.Nil(t, err)
		// The copy that failed at 15s did not hurry the third one.
		if got != 2 {
			t.Fatalf("got %d, want 2", got)
		}
		check.Elapsed(t, start, 30*time.Second)
	})

	check.Bubble(t, "copies that are yet to start still start after a failure", func(t *testing.T) {
		f, calls := hedgeCalls(hedgeAfter(15*time.Second, 0, check.ErrBoom), check.UntilCanceled, hedgeAfter(time.Second, 3, nil))
		start := time.Now()
		got, err := guard.Hedge(10*time.Second, 3, f)(context.Background())
		check.Nil(t, err)
		if got != 3 || calls.Load() != 3 {
			t.Fatalf("got %d from %d calls, want 3 from 3", got, calls.Load())
		}
		check.Elapsed(t, start, 21*time.Second)
	})

	check.Bubble(t, "every failure is joined, in the order of the copies", func(t *testing.T) {
		e0, e1 := errors.New("e0"), errors.New("e1")
		f, _ := hedgeCalls(hedgeAfter(25*time.Second, 0, e0), hedgeAfter(5*time.Second, 0, e1))
		start := time.Now()
		_, err := guard.Hedge(10*time.Second, 2, f)(context.Background())
		check.Is(t, err, e0)
		check.Is(t, err, e1)
		if got, want := err.Error(), "e0\ne1"; got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
		check.Elapsed(t, start, 25*time.Second)
	})

	check.Bubble(t, "a panic cancels the other copies at once and is the error", func(t *testing.T) {
		var ended atomic.Int32
		f, _ := hedgeCalls(
			func(ctx context.Context) (int, error) { defer ended.Add(1); return check.UntilCanceled(ctx) },
			func(context.Context) (int, error) { panic("bug") },
		)
		start := time.Now()
		_, err := guard.Hedge(time.Second, 3, f)(context.Background())
		check.PanicError(t, err, "Hedge[1]", "bug")
		check.NotIs(t, err, context.Canceled)
		if ended.Load() != 1 {
			t.Fatal("the first copy had not ended")
		}
		check.Elapsed(t, start, time.Second)
	})

	check.Bubble(t, "a panic of the first copy starts no other", func(t *testing.T) {
		f, calls := hedgeCalls(check.Panicking("bug"))
		_, err := guard.Hedge(time.Second, 3, f)(context.Background())
		check.PanicError(t, err, "Hedge[0]", "bug")
		if calls.Load() != 1 {
			t.Fatalf("%d calls, want 1", calls.Load())
		}
	})

	check.Bubble(t, "a panic of a loser after a success is reported", func(t *testing.T) {
		var r check.Reports
		ctx := tick.WithHook(context.Background(), r.Hook())
		f, _ := hedgeCalls(
			func(ctx context.Context) (int, error) { <-ctx.Done(); panic("late") },
			check.Value(4),
		)
		got, err := guard.Hedge(time.Second, 2, f)(ctx)
		check.Nil(t, err)
		if got != 4 || r.Count() != 1 {
			t.Fatalf("got %d with %d reports, want 4 with 1", got, r.Count())
		}
		if p := r.Panics()[0]; p.Task != "Hedge[0]" || p.Value != "late" {
			t.Fatalf("reported %v", p)
		}
	})

	check.Bubble(t, "runtime.Goexit is a failure, not a success", func(t *testing.T) {
		goexit := func(context.Context) (int, error) { runtime.Goexit(); return 1, nil }
		// The copy that is a Goexit is not the first, so the caller survives.
		f, _ := hedgeCalls(check.UntilCanceled, goexit)
		_, err := guard.Hedge(time.Second, 2, f)(ctx0(t, 5*time.Second))
		check.Is(t, err, tick.ErrGoexit)
	})

	check.Bubble(t, "a Goexit of the first copy ends the caller, after the others have", func(t *testing.T) {
		var ended atomic.Int32
		done := make(chan struct{})
		go func() {
			defer close(done)
			f, _ := hedgeCalls(
				func(context.Context) (int, error) { time.Sleep(2 * time.Second); runtime.Goexit(); return 0, nil },
				func(ctx context.Context) (int, error) { defer ended.Add(1); return check.UntilCanceled(ctx) },
			)
			_, _ = guard.Hedge(time.Second, 2, f)(context.Background())
			t.Error("Hedge returned")
		}()
		<-done
		if ended.Load() != 1 {
			t.Fatal("the other copy had not ended")
		}
	})

	check.Bubble(t, "the hook sees the name Hedge", func(t *testing.T) {
		var names atomic.Value
		hook := &tick.Hook{TaskStart: func(ctx context.Context, task tick.TaskInfo) context.Context {
			names.Store(task.Name)
			return ctx
		}}
		_, err := guard.Hedge(time.Second, 2, check.Value(1))(tick.WithHook(context.Background(), hook))
		check.Nil(t, err)
		if names.Load() != "Hedge" {
			t.Fatalf("hook saw %v", names.Load())
		}
	})

	check.Bubble(t, "a context that has ended runs nothing", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(context.Background())
		cause := errors.New("stop")
		cancel(cause)
		f, calls := hedgeCalls(check.Value(1))
		_, err := guard.Hedge(time.Second, 2, f)(ctx)
		check.Is(t, err, tick.ErrNotStarted)
		check.Is(t, err, context.Canceled)
		check.Is(t, err, cause)
		if calls.Load() != 0 {
			t.Fatalf("%d calls, want 0", calls.Load())
		}
	})

	check.Bubble(t, "a context that ends midway stops the copies and matches", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		f, calls := hedgeCalls()
		_, err := guard.Hedge(10*time.Second, 5, f)(ctx)
		check.Is(t, err, context.DeadlineExceeded)
		if calls.Load() != 2 {
			t.Fatalf("%d calls, want 2: none starts after the context ended", calls.Load())
		}
	})

	check.Bubble(t, "a copy that ignores the context still ends the call with a matching error", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(context.Background())
		cause := errors.New("stop")
		go func() { time.Sleep(time.Second); cancel(cause) }()
		f, _ := hedgeCalls(hedgeAfterIgnoring(2*time.Second, check.ErrBoom))
		_, err := guard.Hedge(time.Minute, 2, f)(ctx)
		check.Is(t, err, check.ErrBoom)
		check.Is(t, err, context.Canceled)
		check.Is(t, err, cause)
	})

	check.Bubble(t, "a success that comes with the end of the context is kept", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		got, err := guard.Hedge(time.Second, 2, func(context.Context) (int, error) { cancel(); return 7, nil })(ctx)
		check.Nil(t, err)
		if got != 7 {
			t.Fatalf("got %d, want 7", got)
		}
	})

	check.Bubble(t, "the wrapper can be called again", func(t *testing.T) {
		h := guard.Hedge(time.Second, 2, check.Value(1))
		for range 3 {
			if got, err := h(context.Background()); err != nil || got != 1 {
				t.Fatalf("got %d, %v", got, err)
			}
		}
	})

	t.Run("misuse panics", func(t *testing.T) {
		check.Panics(t, func() { guard.Hedge(time.Second, 0, check.Value(1)) })
		check.Panics(t, func() { guard.Hedge(-1, 1, check.Value(1)) })
		guard.Hedge(0, 1, check.Value(1)) // a delay of 0 is allowed
	})

	check.Bubble(t, "mixed outcomes", func(t *testing.T) {
		for round := range 50 {
			ctx, cancel := context.WithCancel(context.Background())
			var r check.Reports
			ctx = tick.WithHook(ctx, r.Hook())
			f, _ := hedgeCalls(
				hedgeAfter(3*time.Second, 0, check.ErrBoom),
				func(context.Context) (int, error) { runtime.Goexit(); return 0, nil },
				func(ctx context.Context) (int, error) { <-ctx.Done(); panic("late") },
				hedgeAfter(time.Duration(round%5)*time.Second, 9, nil),
				func(context.Context) (int, error) { cancel(); return 0, check.ErrBoom },
			)
			done := make(chan struct{})
			go func() { // with a delay of 0, the copy that exits can be the first
				defer close(done)
				got, err := guard.Hedge(time.Duration(round%3)*time.Second, 6, f)(ctx)
				if err == nil && got != 9 {
					t.Errorf("round %d: got %d", round, got)
				}
			}()
			<-done
			cancel()
		}
	})
}

// ctx0 returns a context that ends after d.
func ctx0(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func hedgeAfterIgnoring(d time.Duration, err error) func(context.Context) (int, error) {
	return func(context.Context) (int, error) { time.Sleep(d); return 0, err }
}

func BenchmarkHedgeFast(b *testing.B) {
	b.ReportAllocs()
	h := guard.Hedge(time.Hour, 3, check.Value(1))
	ctx := context.Background()
	for b.Loop() {
		if _, err := h(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

func TestHedgeGoexitWithPanic(t *testing.T) {
	check.Bubble(t, "reports the panic of the other copy", func(t *testing.T) {
		var r check.Reports
		var calls atomic.Int64
		_, err := tick.Run(tick.WithHook(t.Context(), r.Hook()), 1, func(_ context.Context, g *tick.Group) (int, error) {
			return g.Go("h", guard.Hedge(time.Second, 2, func(ctx context.Context) (int, error) {
				if calls.Add(1) == 2 {
					panic("p")
				}
				<-ctx.Done()
				runtime.Goexit()
				return 0, nil
			})).Wait()
		})
		check.Is(t, err, tick.ErrGoexit)
		if r.Count() != 1 {
			t.Fatalf("%d reports", r.Count())
		}
	})
}

func TestHedgeHugeAttempts(t *testing.T) {
	check.Bubble(t, "costs nothing and does not hang", func(t *testing.T) {
		_, err := guard.Hedge(time.Hour, math.MaxInt, check.Failure(check.ErrBoom))(t.Context())
		check.Is(t, err, check.ErrBoom)
	})
}

func ExampleHedge() {
	ctx := context.Background()
	var calls atomic.Int32
	lookUp := func(ctx context.Context) (string, error) {
		if calls.Add(1) == 1 {
			<-ctx.Done() // the first call is stuck
			return "", ctx.Err()
		}
		return "found", nil
	}

	lookUpFast := guard.Hedge(20*time.Millisecond, 2, lookUp)

	answer, err := lookUpFast(ctx)

	fmt.Println(answer, err, "after", calls.Load(), "calls")
	// Output: found <nil> after 2 calls
}
