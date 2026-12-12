package tick_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leonardomso/tick"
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
		return untilCanceled(ctx)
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
	bubble(t, "an answer before the delay starts no other copy", func(t *testing.T) {
		f, calls := hedgeCalls(hedgeAfter(time.Second, 1, nil))
		start := time.Now()
		got, err := tick.Hedge(time.Minute, 3, f)(context.Background())
		wantNil(t, err)
		if got != 1 || calls.Load() != 1 {
			t.Fatalf("got %d from %d calls, want 1 from 1", got, calls.Load())
		}
		wantElapsed(t, start, time.Second)
	})

	bubble(t, "a copy starts each time the delay passes", func(t *testing.T) {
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
			return untilCanceled(ctx)
		}
		got, err := tick.Hedge(10*time.Second, 5, f)(context.Background())
		wantNil(t, err)
		if got != 3 || fmt.Sprint(starts) != "[0s 10s 20s]" {
			t.Fatalf("got %d, starts %v", got, starts)
		}
		wantElapsed(t, begin, 20*time.Second)
	})

	bubble(t, "the first success wins, and the others are canceled and awaited", func(t *testing.T) {
		var ended atomic.Int32
		f, _ := hedgeCalls(
			func(ctx context.Context) (int, error) { defer ended.Add(1); return untilCanceled(ctx) },
			func(ctx context.Context) (int, error) { defer ended.Add(1); return untilCanceled(ctx) },
			func(ctx context.Context) (int, error) { defer ended.Add(1); return 7, nil },
		)
		got, err := tick.Hedge(time.Second, 3, f)(context.Background())
		wantNil(t, err)
		if got != 7 || ended.Load() != 3 {
			t.Fatalf("got %d with %d ended, want 7 with 3", got, ended.Load())
		}
	})

	bubble(t, "attempts is the most calls, the first included", func(t *testing.T) {
		f, calls := hedgeCalls(
			hedgeAfter(time.Hour, 0, errBoom), hedgeAfter(time.Hour, 0, errBoom), hedgeAfter(time.Hour, 0, errBoom))
		_, err := tick.Hedge(time.Second, 2, f)(context.Background())
		wantIs(t, err, errBoom)
		if calls.Load() != 2 {
			t.Fatalf("%d calls, want 2", calls.Load())
		}
	})

	bubble(t, "a single attempt is a plain call", func(t *testing.T) {
		f, calls := hedgeCalls(hedgeAfter(time.Hour, 5, nil))
		got, err := tick.Hedge(time.Second, 1, f)(context.Background())
		wantNil(t, err)
		if got != 5 || calls.Load() != 1 {
			t.Fatalf("got %d from %d calls", got, calls.Load())
		}
	})

	bubble(t, "a failure starts no new copy", func(t *testing.T) {
		f, calls := hedgeCalls(failure(errBoom))
		start := time.Now()
		_, err := tick.Hedge(time.Second, 3, f)(context.Background())
		if err != errBoom {
			t.Fatalf("got %v, want the error itself", err)
		}
		if calls.Load() != 1 {
			t.Fatalf("%d calls, want 1", calls.Load())
		}
		wantElapsed(t, start, 0)
	})

	bubble(t, "a failure waits for the copies that run, and a success of one wins", func(t *testing.T) {
		f, _ := hedgeCalls(hedgeAfter(15*time.Second, 0, errBoom), hedgeAfter(20*time.Second, 2, nil))
		start := time.Now()
		got, err := tick.Hedge(10*time.Second, 3, f)(context.Background())
		wantNil(t, err)
		// The copy that failed at 15s did not hurry the third one.
		if got != 2 {
			t.Fatalf("got %d, want 2", got)
		}
		wantElapsed(t, start, 30*time.Second)
	})

	bubble(t, "copies that are yet to start still start after a failure", func(t *testing.T) {
		f, calls := hedgeCalls(hedgeAfter(15*time.Second, 0, errBoom), untilCanceled, hedgeAfter(time.Second, 3, nil))
		start := time.Now()
		got, err := tick.Hedge(10*time.Second, 3, f)(context.Background())
		wantNil(t, err)
		if got != 3 || calls.Load() != 3 {
			t.Fatalf("got %d from %d calls, want 3 from 3", got, calls.Load())
		}
		wantElapsed(t, start, 21*time.Second)
	})

	bubble(t, "every failure is joined, in the order of the copies", func(t *testing.T) {
		e0, e1 := errors.New("e0"), errors.New("e1")
		f, _ := hedgeCalls(hedgeAfter(25*time.Second, 0, e0), hedgeAfter(5*time.Second, 0, e1))
		start := time.Now()
		_, err := tick.Hedge(10*time.Second, 2, f)(context.Background())
		wantIs(t, err, e0)
		wantIs(t, err, e1)
		if got, want := err.Error(), "e0\ne1"; got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
		wantElapsed(t, start, 25*time.Second)
	})

	bubble(t, "a panic cancels the other copies at once and is the error", func(t *testing.T) {
		var ended atomic.Int32
		f, _ := hedgeCalls(
			func(ctx context.Context) (int, error) { defer ended.Add(1); return untilCanceled(ctx) },
			func(context.Context) (int, error) { panic("bug") },
		)
		start := time.Now()
		_, err := tick.Hedge(time.Second, 3, f)(context.Background())
		wantPanicError(t, err, "Hedge[1]", "bug")
		wantNotIs(t, err, context.Canceled)
		if ended.Load() != 1 {
			t.Fatal("the first copy had not ended")
		}
		wantElapsed(t, start, time.Second)
	})

	bubble(t, "a panic of the first copy starts no other", func(t *testing.T) {
		f, calls := hedgeCalls(panicking("bug"))
		_, err := tick.Hedge(time.Second, 3, f)(context.Background())
		wantPanicError(t, err, "Hedge[0]", "bug")
		if calls.Load() != 1 {
			t.Fatalf("%d calls, want 1", calls.Load())
		}
	})

	bubble(t, "a panic of a loser after a success is reported", func(t *testing.T) {
		var r reports
		ctx := tick.WithHook(context.Background(), r.hook())
		f, _ := hedgeCalls(
			func(ctx context.Context) (int, error) { <-ctx.Done(); panic("late") },
			value(4),
		)
		got, err := tick.Hedge(time.Second, 2, f)(ctx)
		wantNil(t, err)
		if got != 4 || r.count() != 1 {
			t.Fatalf("got %d with %d reports, want 4 with 1", got, r.count())
		}
		if p := r.list[0]; p.Task != "Hedge[0]" || p.Value != "late" {
			t.Fatalf("reported %v", p)
		}
	})

	bubble(t, "runtime.Goexit is a failure, not a success", func(t *testing.T) {
		goexit := func(context.Context) (int, error) { runtime.Goexit(); return 1, nil }
		// The copy that is a Goexit is not the first, so the caller survives.
		f, _ := hedgeCalls(untilCanceled, goexit)
		_, err := tick.Hedge(time.Second, 2, f)(ctx0(t, 5*time.Second))
		wantIs(t, err, tick.ErrGoexit)
	})

	bubble(t, "a Goexit of the first copy ends the caller, after the others have", func(t *testing.T) {
		var ended atomic.Int32
		done := make(chan struct{})
		go func() {
			defer close(done)
			f, _ := hedgeCalls(
				func(context.Context) (int, error) { time.Sleep(2 * time.Second); runtime.Goexit(); return 0, nil },
				func(ctx context.Context) (int, error) { defer ended.Add(1); return untilCanceled(ctx) },
			)
			_, _ = tick.Hedge(time.Second, 2, f)(context.Background())
			t.Error("Hedge returned")
		}()
		<-done
		if ended.Load() != 1 {
			t.Fatal("the other copy had not ended")
		}
	})

	bubble(t, "the hook sees the name Hedge", func(t *testing.T) {
		var names atomic.Value
		hook := &tick.Hook{TaskStart: func(ctx context.Context, task tick.TaskInfo) context.Context {
			names.Store(task.Name)
			return ctx
		}}
		_, err := tick.Hedge(time.Second, 2, value(1))(tick.WithHook(context.Background(), hook))
		wantNil(t, err)
		if names.Load() != "Hedge" {
			t.Fatalf("hook saw %v", names.Load())
		}
	})

	bubble(t, "a context that has ended runs nothing", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(context.Background())
		cause := errors.New("stop")
		cancel(cause)
		f, calls := hedgeCalls(value(1))
		_, err := tick.Hedge(time.Second, 2, f)(ctx)
		wantIs(t, err, tick.ErrNotStarted)
		wantIs(t, err, context.Canceled)
		wantIs(t, err, cause)
		if calls.Load() != 0 {
			t.Fatalf("%d calls, want 0", calls.Load())
		}
	})

	bubble(t, "a context that ends midway stops the copies and matches", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		f, calls := hedgeCalls()
		_, err := tick.Hedge(10*time.Second, 5, f)(ctx)
		wantIs(t, err, context.DeadlineExceeded)
		if calls.Load() != 2 {
			t.Fatalf("%d calls, want 2: none starts after the context ended", calls.Load())
		}
	})

	bubble(t, "a copy that ignores the context still ends the call with a matching error", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(context.Background())
		cause := errors.New("stop")
		go func() { time.Sleep(time.Second); cancel(cause) }()
		f, _ := hedgeCalls(hedgeAfterIgnoring(2*time.Second, errBoom))
		_, err := tick.Hedge(time.Minute, 2, f)(ctx)
		wantIs(t, err, errBoom)
		wantIs(t, err, context.Canceled)
		wantIs(t, err, cause)
	})

	bubble(t, "a success that comes with the end of the context is kept", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		got, err := tick.Hedge(time.Second, 2, func(context.Context) (int, error) { cancel(); return 7, nil })(ctx)
		wantNil(t, err)
		if got != 7 {
			t.Fatalf("got %d, want 7", got)
		}
	})

	bubble(t, "the wrapper can be called again", func(t *testing.T) {
		h := tick.Hedge(time.Second, 2, value(1))
		for range 3 {
			if got, err := h(context.Background()); err != nil || got != 1 {
				t.Fatalf("got %d, %v", got, err)
			}
		}
	})

	t.Run("misuse panics", func(t *testing.T) {
		wantPanic(t, func() { tick.Hedge(time.Second, 0, value(1)) })
		wantPanic(t, func() { tick.Hedge(-1, 1, value(1)) })
		tick.Hedge(0, 1, value(1)) // a delay of 0 is allowed
	})

	bubble(t, "mixed outcomes", func(t *testing.T) {
		for round := range 50 {
			ctx, cancel := context.WithCancel(context.Background())
			var r reports
			ctx = tick.WithHook(ctx, r.hook())
			f, _ := hedgeCalls(
				hedgeAfter(3*time.Second, 0, errBoom),
				func(context.Context) (int, error) { runtime.Goexit(); return 0, nil },
				func(ctx context.Context) (int, error) { <-ctx.Done(); panic("late") },
				hedgeAfter(time.Duration(round%5)*time.Second, 9, nil),
				func(context.Context) (int, error) { cancel(); return 0, errBoom },
			)
			done := make(chan struct{})
			go func() { // with a delay of 0, the copy that exits can be the first
				defer close(done)
				got, err := tick.Hedge(time.Duration(round%3)*time.Second, 6, f)(ctx)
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
	h := tick.Hedge(time.Hour, 3, value(1))
	ctx := context.Background()
	for b.Loop() {
		if _, err := h(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

func ExampleHedge() {
	var calls atomic.Int32
	lookup := func(ctx context.Context) (string, error) {
		if calls.Add(1) == 1 {
			<-ctx.Done() // the first call is stuck
			return "", ctx.Err()
		}
		return "found", nil
	}

	answer, err := tick.Hedge(time.Millisecond, 2, lookup)(context.Background())
	fmt.Println(answer, err, calls.Load())
	// Output: found <nil> 2
}
