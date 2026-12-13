package item_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

func TestForEach(t *testing.T) {
	items := []int{1, 2, 3, 4}
	check.Bubble(t, "calls f for each item, up to the limit", func(t *testing.T) {
		start := time.Now()
		var sum atomic.Int64
		check.Nil(t, tick.ForEach(t.Context(), 2, "add", items, func(_ context.Context, n int) error {
			time.Sleep(time.Second)
			sum.Add(int64(n))
			return nil
		}))
		if sum.Load() != 10 {
			t.Fatalf("got the sum %d, want 10", sum.Load())
		}
		check.Elapsed(t, start, 2*time.Second)
	})
	check.Bubble(t, "the first failure cancels the others", func(t *testing.T) {
		start := time.Now()
		err := tick.ForEach(t.Context(), 4, "wait", items, func(ctx context.Context, n int) error {
			if n == 3 {
				return check.ErrBoom
			}
			_, err := check.UntilCanceled(ctx)
			return err
		})
		if err != check.ErrBoom {
			t.Fatalf("got %v, want %v", err, check.ErrBoom)
		}
		check.Elapsed(t, start, 0)
	})
	check.Bubble(t, "a panic names the item", func(t *testing.T) {
		err := tick.ForEach(t.Context(), 2, "save", items, func(_ context.Context, n int) error {
			if n == 2 {
				panic("p")
			}
			return nil
		})
		check.PanicError(t, err, "save[1]", "p")
	})
	check.Bubble(t, "Goexit, no items, an ended context and a wrong limit", func(t *testing.T) {
		exit := func(context.Context, int) error { runtime.Goexit(); return nil }
		check.Is(t, tick.ForEach(t.Context(), 2, "exit", items, exit), tick.ErrGoexit)
		check.Nil(t, tick.ForEach(t.Context(), 2, "none", nil, exit))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		err := tick.ForEach(ctx, 2, "late", items, exit)
		check.Is(t, err, tick.ErrNotStarted)
		check.Is(t, err, context.Canceled)
		check.Panics(t, func() { _ = tick.ForEach(t.Context(), 0, "limit", items, exit) })
	})
	check.Bubble(t, "f is nil", func(t *testing.T) {
		err := tick.ForEach[int](t.Context(), 1, "nil", items, nil)
		if p, ok := errors.AsType[*tick.PanicError](err); !ok || p.Task != "nil[0]" {
			t.Fatalf("got %v, want the panic of nil[0]", err)
		}
	})
}

// observed runs f without a hook and with two kinds of them, because a worker treats them apart.
func observed(t *testing.T, name string, f func(t *testing.T, ctx context.Context)) {
	t.Helper()
	check.Bubble(t, name, func(t *testing.T) { f(t, t.Context()) })
	check.Bubble(t, name+", with a hook", func(t *testing.T) {
		var starts, ends atomic.Int64
		hook := &tick.Hook{
			TaskStart: func(ctx context.Context, _ tick.TaskInfo) context.Context { starts.Add(1); return ctx },
			TaskEnd:   func(context.Context, tick.TaskInfo, error) { ends.Add(1) },
		}
		f(t, tick.WithHook(t.Context(), hook))
		if starts.Load() != ends.Load() {
			t.Errorf("the hook saw %d starts and %d ends", starts.Load(), ends.Load())
		}
	})
	check.Bubble(t, name+", with a hook for panics", func(t *testing.T) {
		f(t, tick.WithHook(t.Context(), &tick.Hook{Panicked: func(context.Context, *tick.PanicError) {}}))
	})
}

func TestMapAll(t *testing.T) {
	observed(t, "an error cancels nothing", func(t *testing.T, ctx context.Context) {
		got, err := tick.MapAll(ctx, 2, "half", []int{2, 3, 4, 5}, func(ctx context.Context, n int) (int, error) {
			time.Sleep(time.Duration(n) * time.Second)
			if n%2 != 0 {
				return -n, fmt.Errorf("odd %d: %w", n, check.ErrBoom)
			}
			return n / 2, ctx.Err()
		})
		if len(got) != 4 || got[0] != (tick.Result[int]{Value: 1}) || got[2] != (tick.Result[int]{Value: 2}) {
			t.Fatalf("got %v", got)
		}
		for _, i := range []int{1, 3} {
			check.Is(t, got[i].Err, check.ErrBoom)
			check.Is(t, err, got[i].Err)
		}
		if got[1].Value != -3 {
			t.Errorf("got %d with the error, want what f returned", got[1].Value)
		}
	})
	observed(t, "without a failure", func(t *testing.T, ctx context.Context) {
		got, err := tick.MapAll(ctx, 3, "same", []int{7, 8}, func(_ context.Context, n int) (int, error) { return n, nil })
		check.Nil(t, err)
		if !slices.Equal(got, []tick.Result[int]{{Value: 7}, {Value: 8}}) {
			t.Fatalf("got %v", got)
		}
	})
	observed(t, "a panic cancels the rest", func(t *testing.T, ctx context.Context) {
		got, err := tick.MapAll(ctx, 2, "m", []int{0, 1, 2, 3}, func(ctx context.Context, n int) (int, error) {
			if n == 1 {
				time.Sleep(time.Second)
				panic("bad")
			}
			return check.UntilCanceled(ctx)
		})
		check.PanicError(t, err, "m[1]", "bad")
		check.PanicError(t, got[1].Err, "m[1]", "bad")
		check.Is(t, got[0].Err, context.Canceled)
		check.NotIs(t, got[0].Err, tick.ErrNotStarted)
		for _, r := range got[2:] {
			check.Is(t, r.Err, tick.ErrNotStarted)
			check.Is(t, r.Err, context.Canceled)
		}
	})
	observed(t, "Goexit in every item, with each limit", func(t *testing.T, ctx context.Context) {
		for limit := tick.Limit(1); limit < 5; limit++ {
			var calls atomic.Int64
			got, err := tick.MapAll(ctx, limit, "exit", make([]int, 50), func(context.Context, int) (int, error) {
				calls.Add(1)
				runtime.Goexit()
				return 0, nil
			})
			check.Is(t, err, tick.ErrGoexit)
			if calls.Load() != 50 {
				t.Fatalf("limit %d: %d calls, want 50", limit, calls.Load())
			}
			for _, r := range got {
				check.Is(t, r.Err, tick.ErrGoexit)
			}
		}
	})
	observed(t, "a single failure is the error itself", func(t *testing.T, ctx context.Context) {
		for _, fail := range []func() error{
			func() error { return check.ErrBoom },
			func() error { panic("p") },
			func() error { runtime.Goexit(); return nil },
		} {
			got, err := tick.MapAll(ctx, 2, "m", []int{1}, func(context.Context, int) (int, error) { return 0, fail() })
			if err == nil || err != got[0].Err {
				t.Errorf("got the error %v, want only %v", err, got[0].Err)
			}
		}
	})
	observed(t, "Goexit keeps the limit", func(t *testing.T, ctx context.Context) {
		start := time.Now()
		var running atomic.Int64
		_, err := tick.MapAll(ctx, 3, "exit", make([]int, 12), func(context.Context, int) (int, error) {
			if running.Add(1) > 3 {
				t.Error("over the limit")
			}
			defer running.Add(-1)
			time.Sleep(time.Second)
			runtime.Goexit()
			return 0, nil
		})
		check.Is(t, err, tick.ErrGoexit)
		check.Elapsed(t, start, 4*time.Second)
	})
	check.Bubble(t, "no items, and a wrong limit", func(t *testing.T) {
		got, err := tick.MapAll[int, int](t.Context(), 1, "none", nil, nil)
		check.Nil(t, err)
		if got == nil || len(got) != 0 {
			t.Fatalf("got %v", got)
		}
		check.Panics(t, func() { _, _ = tick.MapAll[int, int](t.Context(), 0, "limit", nil, nil) })
	})
}

func TestMapAllCancel(t *testing.T) {
	stop := errors.New("stop")
	observed(t, "before the start", func(t *testing.T, ctx context.Context) {
		ctx, cancel := context.WithCancelCause(ctx)
		cancel(stop)
		got, err := tick.MapAll(ctx, 2, "m", []int{1, 2}, func(context.Context, int) (int, error) { t.Error("ran"); return 0, nil })
		for _, e := range []error{err, got[0].Err, got[1].Err} {
			check.Is(t, e, tick.ErrNotStarted)
			check.Is(t, e, context.Canceled)
			check.Is(t, e, stop)
		}
	})
	observed(t, "in the middle", func(t *testing.T, ctx context.Context) {
		ctx, cancel := context.WithCancelCause(ctx)
		got, err := tick.MapAll(ctx, 1, "m", []int{0, 1, 2, 3}, func(_ context.Context, n int) (int, error) {
			if n == 1 {
				cancel(stop)
			}
			return n, nil
		})
		check.Is(t, err, stop)
		check.Is(t, err, context.Canceled)
		check.Nil(t, got[0].Err)
		check.Nil(t, got[1].Err)
		check.Is(t, got[2].Err, tick.ErrNotStarted)
		check.Is(t, got[3].Err, tick.ErrNotStarted)
	})
	observed(t, "after the last item", func(t *testing.T, ctx context.Context) {
		ctx, cancel := context.WithCancelCause(ctx)
		_, err := tick.MapAll(ctx, 1, "m", []int{0, 1}, func(_ context.Context, n int) (int, error) {
			if n == 1 {
				cancel(stop)
			}
			return n, nil
		})
		check.Nil(t, err)
	})
	observed(t, "by an item that calls Goexit", func(t *testing.T, ctx context.Context) {
		ctx, cancel := context.WithCancelCause(ctx)
		got, err := tick.MapAll(ctx, 1, "m", []int{0, 1}, func(context.Context, int) (int, error) {
			cancel(stop)
			runtime.Goexit()
			return 0, nil
		})
		check.Is(t, got[0].Err, tick.ErrGoexit)
		check.Is(t, got[1].Err, tick.ErrNotStarted)
		check.Is(t, err, tick.ErrGoexit)
		check.Is(t, err, stop) // item 1 was cut, also if no worker saw it
	})
}

func TestMapAllNamesThePanicOfAnErrorMethod(t *testing.T) {
	observed(t, "Unwrap", func(t *testing.T, ctx context.Context) {
		got, err := tick.MapAll(ctx, 1, "m", []int{0, 1}, func(_ context.Context, n int) (int, error) {
			if n == 1 {
				return 0, brokenError{}
			}
			return n, nil
		})
		check.PanicError(t, err, "m[1]", "broken")
		check.PanicError(t, got[1].Err, "m[1]", "broken")
	})
}

type brokenError struct{}

func (brokenError) Error() string { return "broken" }
func (brokenError) Unwrap() error { panic("broken") }

// With slow items, a worker starts one for each CPU. That must also keep the limit.
func TestMapWithSlowItems(t *testing.T) {
	for limit := range 5 {
		check.Bubble(t, fmt.Sprint("limit ", limit+1), func(t *testing.T) {
			start := time.Now()
			var running, highest atomic.Int64
			_, err := tick.Map(t.Context(), tick.Limit(limit+1), "slow", make([]int, 60), func(context.Context, int) (int, error) {
				now := running.Add(1)
				defer running.Add(-1)
				for old := highest.Load(); now > old && !highest.CompareAndSwap(old, now); old = highest.Load() {
				}
				time.Sleep(time.Second)
				return 0, nil
			})
			check.Nil(t, err)
			if highest.Load() != int64(limit+1) {
				t.Errorf("%d calls ran at once, want %d", highest.Load(), limit+1)
			}
			check.Elapsed(t, start, time.Duration(60/(limit+1))*time.Second)
		})
	}
	check.Bubble(t, "a slow item holds back no other one", func(t *testing.T) {
		var done atomic.Int64
		_, err := tick.Map(t.Context(), 2, "m", make([]int, 100), func(context.Context, int) (int, error) {
			if done.Add(1) == 1 {
				synctest.Wait() // the other worker does all the rest
				if done.Load() != 100 {
					t.Errorf("%d items ran, want 100", done.Load())
				}
			}
			return 0, nil
		})
		check.Nil(t, err)
	})
}
