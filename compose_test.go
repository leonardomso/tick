package tick_test

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leonardomso/tick"
)

func TestMap(t *testing.T) {
	items := []int{5, 4, 3, 2, 1}

	bubble(t, "keeps the order and the limit", func(t *testing.T) {
		start := time.Now()
		got, err := tick.Map(t.Context(), 5, "sleep", items, func(_ context.Context, n int) (int, error) {
			time.Sleep(time.Duration(n) * time.Second)
			return n * n, nil
		})
		wantNil(t, err)
		if !slices.Equal(got, []int{25, 16, 9, 4, 1}) {
			t.Fatalf("got %v", got)
		}
		wantElapsed(t, start, 5*time.Second)

		start = time.Now()
		_, err = tick.Map(t.Context(), 2, "sleep", items[:4], func(context.Context, int) (int, error) { time.Sleep(time.Second); return 0, nil })
		wantNil(t, err)
		wantElapsed(t, start, 2*time.Second)
	})

	bubble(t, "a failure stops the rest", func(t *testing.T) {
		var calls atomic.Int64
		got, err := tick.Map(t.Context(), 1, "fail", items, func(_ context.Context, n int) (int, error) {
			if calls.Add(1) == 2 {
				return 0, errBoom
			}
			return n, nil
		})
		if err != errBoom || got != nil || calls.Load() != 2 {
			t.Fatalf("got %v, %v after %d calls", got, err, calls.Load())
		}
	})

	bubble(t, "a panic names the item", func(t *testing.T) {
		_, err := tick.Map(t.Context(), 2, "fetch", items, func(_ context.Context, n int) (int, error) {
			if n == 2 {
				panic("p")
			}
			return n, nil
		})
		wantPanicError(t, err, "fetch[3]", "p")
	})

	bubble(t, "Goexit is a failure", func(t *testing.T) {
		_, err := tick.Map(t.Context(), 2, "exit", items, func(context.Context, int) (int, error) { runtime.Goexit(); return 0, nil })
		wantIs(t, err, tick.ErrGoexit)
	})

	bubble(t, "a cancel with items left is an error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		_, err := tick.Map(ctx, 1, "cancel", items, func(_ context.Context, n int) (int, error) { cancel(); return n, nil })
		wantIs(t, err, context.Canceled)
	})

	bubble(t, "no items", func(t *testing.T) {
		got, err := tick.Map(t.Context(), 1, "none", nil, func(_ context.Context, n int) (int, error) { return n, nil })
		wantNil(t, err)
		if got == nil || len(got) != 0 {
			t.Fatalf("got %v", got)
		}
	})
}

func TestTimeout(t *testing.T) {
	bubble(t, "ends the context", func(t *testing.T) {
		start := time.Now()
		_, err := tick.Timeout(time.Second, untilCanceled)(t.Context())
		wantIs(t, err, context.DeadlineExceeded)
		wantElapsed(t, start, time.Second)
	})
	bubble(t, "names the deadline when the task returns its own error", func(t *testing.T) {
		_, err := tick.Timeout(time.Second, func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, errBoom })(t.Context())
		wantIs(t, err, context.DeadlineExceeded)
		wantIs(t, err, errBoom)
	})
	bubble(t, "leaves other results alone", func(t *testing.T) {
		v, err := tick.Timeout(time.Second, after(2*time.Second))(t.Context())
		if v != 1 || err != nil {
			t.Fatalf("got %d, %v", v, err)
		}
		if _, err := tick.Timeout(time.Second, failure(errBoom))(t.Context()); err != errBoom {
			t.Fatalf("got %v", err)
		}
	})
	bubble(t, "a cancel of the parent is not a timeout", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := tick.Timeout(time.Second, untilCanceled)(ctx)
		wantNotIs(t, err, context.DeadlineExceeded)
	})
}

func TestRetry(t *testing.T) {
	flaky := func(calls *int, failures int) func(context.Context) (int, error) {
		return func(context.Context) (int, error) {
			if *calls++; *calls <= failures {
				return 0, errBoom
			}
			return *calls, nil
		}
	}

	bubble(t, "until it succeeds", func(t *testing.T) {
		calls := 0
		v, err := tick.Retry(tick.RetryPolicy{Attempts: 3}, flaky(&calls, 2))(t.Context())
		if v != 3 || err != nil {
			t.Fatalf("got %d, %v", v, err)
		}
	})
	bubble(t, "gives up after the attempts", func(t *testing.T) {
		calls := 0
		_, err := tick.Retry(tick.RetryPolicy{Attempts: 3}, flaky(&calls, 9))(t.Context())
		wantIs(t, err, errBoom)
		if calls != 3 {
			t.Fatalf("called %d times", calls)
		}
	})
	bubble(t, "only if RetryIf allows it", func(t *testing.T) {
		calls := 0
		policy := tick.RetryPolicy{Attempts: 3, RetryIf: func(err error) bool { return !errors.Is(err, errBoom) }}
		if _, err := tick.Retry(policy, flaky(&calls, 9))(t.Context()); err != errBoom || calls != 1 {
			t.Fatalf("got %v after %d calls", err, calls)
		}
	})
	bubble(t, "doubles the wait, with jitter, up to the maximum", func(t *testing.T) {
		for range 50 {
			var times []time.Time
			policy := tick.RetryPolicy{Attempts: 5, Backoff: tick.Backoff{Min: time.Second, Max: 3 * time.Second}}
			_, _ = tick.Retry(policy, func(context.Context) (int, error) {
				times = append(times, time.Now())
				return 0, errBoom
			})(t.Context())
			for i, want := range []time.Duration{time.Second, 2 * time.Second, 3 * time.Second, 3 * time.Second} {
				if got := times[i+1].Sub(times[i]); got < want/2 || got > want {
					t.Fatalf("wait %d was %v, want %v to %v", i, got, want/2, want)
				}
			}
		}
	})
	bubble(t, "stops when the context ends", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		calls := 0
		start := time.Now()
		_, err := tick.Retry(tick.RetryPolicy{Attempts: 9, Backoff: tick.Backoff{Min: time.Hour}}, flaky(&calls, 9))(ctx)
		wantIs(t, err, context.DeadlineExceeded)
		wantIs(t, err, errBoom)
		wantElapsed(t, start, time.Second)
	})
	bubble(t, "never repeats a panic", func(t *testing.T) {
		calls := 0
		_, err := tick.Retry(tick.RetryPolicy{Attempts: 3}, func(ctx context.Context) (int, error) {
			calls++
			return tick.Run(ctx, 1, func(*tick.Group) (int, error) { panic("p") })
		})(t.Context())
		wantPanicError(t, err, "Run", "p")
		if calls != 1 {
			t.Fatalf("called %d times", calls)
		}
	})
	bubble(t, "stacks with Timeout", func(t *testing.T) {
		start := time.Now()
		_, err := tick.Retry(tick.RetryPolicy{Attempts: 2}, tick.Timeout(time.Second, untilCanceled))(t.Context())
		wantIs(t, err, context.DeadlineExceeded)
		wantElapsed(t, start, 2*time.Second)
	})
	wantPanic(t, func() { tick.Retry(tick.RetryPolicy{}, value(1)) })
}

func TestHook(t *testing.T) {
	type key struct{}

	bubble(t, "sees start and end, and passes its context on", func(t *testing.T) {
		ends := map[string]error{}
		hook := &tick.Hook{
			TaskStart: func(ctx context.Context, task tick.TaskInfo) context.Context {
				return context.WithValue(ctx, key{}, task.Name)
			},
			TaskEnd: func(ctx context.Context, task tick.TaskInfo, err error) {
				if ctx.Value(key{}) != task.Name {
					t.Errorf("TaskEnd got value %v", ctx.Value(key{}))
				}
				ends[task.Name] = err
			},
		}
		_, err := tick.RunAll(tick.WithHook(t.Context(), hook), 1, func(g *tick.Group) (none, error) {
			v, err := g.Go("ok", func(ctx context.Context) (any, error) { return ctx.Value(key{}), nil }).Wait()
			if v != "ok" || err != nil {
				t.Errorf("got %v, %v", v, err)
			}
			g.Go("bad", failure(errBoom))
			// A nested group inherits the hook.
			g.Go("outer", func(ctx context.Context) (int, error) {
				return tick.Run(ctx, 1, func(g *tick.Group) (int, error) { return g.Go("inner", value(1)).Wait() })
			})
			g.Go("exit", func(context.Context) (none, error) { runtime.Goexit(); return none{}, nil })
			g.Go("panic", panicking("p"))
			return none{}, nil
		})
		wantIs(t, err, errBoom)
		if len(ends) != 6 || ends["ok"] != nil || ends["inner"] != nil {
			t.Fatalf("got %v", ends)
		}
		wantIs(t, ends["bad"], errBoom)
		wantIs(t, ends["exit"], tick.ErrGoexit)
		wantPanicError(t, ends["panic"], "panic", "p")
	})

	bubble(t, "sees each item of a Map once", func(t *testing.T) {
		var n atomic.Int64
		hook := &tick.Hook{TaskEnd: func(context.Context, tick.TaskInfo, error) { n.Add(1) }}
		_, err := tick.Map(tick.WithHook(t.Context(), hook), 2, "m", make([]int, 7), func(context.Context, int) (int, error) { return 0, nil })
		wantNil(t, err)
		if n.Load() != 7 {
			t.Fatalf("got %d", n.Load())
		}
	})

	bubble(t, "a panic in it fails the task", func(t *testing.T) {
		for _, hook := range []*tick.Hook{
			{TaskStart: func(context.Context, tick.TaskInfo) context.Context { panic("h") }},
			{TaskEnd: func(context.Context, tick.TaskInfo, error) { panic("h") }},
		} {
			_, err := tick.Run(tick.WithHook(t.Context(), hook), 1, func(g *tick.Group) (int, error) { return g.Go("t", value(1)).Wait() })
			wantPanicError(t, err, "t", "h")
		}
	})

	bubble(t, "nil removes it", func(t *testing.T) {
		ctx := tick.WithHook(t.Context(), &tick.Hook{TaskEnd: func(context.Context, tick.TaskInfo, error) { t.Error("called") }})
		_, err := tick.Run(tick.WithHook(ctx, nil), 1, func(g *tick.Group) (int, error) { return g.Go("t", value(1)).Wait() })
		wantNil(t, err)
	})
}
