package item_test

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/trace"
)

func TestForEachIndex(t *testing.T) {
	observed(t, "calls f once for each index, and the writes are visible", func(t *testing.T, ctx context.Context) {
		for _, limit := range []tick.Limit{1, 3, tick.PerCPU(), tick.NoLimit} {
			got := make([]int, 1000)
			check.Nil(t, tick.ForEachIndex(ctx, limit, "add", len(got), func(_ context.Context, i int) error {
				got[i] += i + 1 // the race detector finds a second call
				return nil
			}))
			for i, n := range got {
				if n != i+1 {
					t.Fatalf("limit %d: element %d is %d", limit, i, n)
				}
			}
		}
	})
	observed(t, "keeps the limit", func(t *testing.T, ctx context.Context) {
		start := time.Now()
		check.Nil(t, tick.ForEachIndex(ctx, 2, "sleep", 6, func(context.Context, int) error { time.Sleep(time.Second); return nil }))
		check.Elapsed(t, start, 3*time.Second)
	})
	observed(t, "the first failure cancels the others", func(t *testing.T, ctx context.Context) {
		var calls atomic.Int64
		err := tick.ForEachIndex(ctx, 2, "wait", 9, func(ctx context.Context, i int) error {
			calls.Add(1)
			if i == 1 {
				time.Sleep(time.Second)
				return check.ErrBoom
			}
			_, err := check.UntilCanceled(ctx)
			return err
		})
		if err != check.ErrBoom || calls.Load() != 2 {
			t.Fatalf("got %v after %d calls", err, calls.Load())
		}
	})
	observed(t, "a panic, Goexit and a broken error name the index", func(t *testing.T, ctx context.Context) {
		run := func(end func() error) error {
			return tick.ForEachIndex(ctx, 2, "save", 3, func(_ context.Context, i int) error {
				if i == 2 {
					return end()
				}
				return nil
			})
		}
		check.PanicError(t, run(func() error { panic("p") }), "save[2]", "p")
		check.PanicError(t, run(func() error { return brokenError{} }), "save[2]", "broken")
		check.Is(t, run(func() error { runtime.Goexit(); return nil }), tick.ErrGoexit)
	})
	observed(t, "f is nil", func(t *testing.T, ctx context.Context) {
		for _, err := range []error{
			tick.ForEachIndex(ctx, 1, "nil", 1, nil),
			tick.ForEach[int](ctx, 1, "nil", []int{1}, nil),
		} {
			p, ok := errors.AsType[*tick.PanicError](err)
			if !ok || p.Task != "nil[0]" {
				t.Fatalf("got %v, want the panic of nil[0]", err)
			}
			if e, ok := p.Value.(error); !ok || e.Error() != "runtime error: invalid memory address or nil pointer dereference" {
				t.Errorf("got the panic %v, want that of a nil function", p.Value)
			}
		}
	})
	check.Bubble(t, "a cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		var calls atomic.Int64
		f := func(_ context.Context, i int) error {
			if calls.Add(1); i == 1 {
				cancel(check.ErrBoom)
			}
			return nil
		}
		check.Is(t, tick.ForEachIndex(ctx, 1, "cut", 4, f), check.ErrBoom)
		if calls.Load() != 2 {
			t.Fatalf("%d calls, want 2", calls.Load())
		}
		err := tick.ForEachIndex(ctx, 1, "late", 4, f)
		for _, target := range []error{tick.ErrNotStarted, context.Canceled, check.ErrBoom} {
			check.Is(t, err, target)
		}
		check.Nil(t, tick.ForEachIndex(ctx, 1, "none", 0, f)) // there was no work to cut
		if calls.Load() != 2 {
			t.Fatal("a call started after the end of the context")
		}
	})
	t.Run("misuse", func(t *testing.T) {
		never := func(context.Context, int) error { t.Error("ran"); return nil }
		check.Panics(t, func() { _ = tick.ForEachIndex(t.Context(), 1, "n", -1, never) })
		check.Panics(t, func() { _ = tick.ForEachIndex(t.Context(), 0, "limit", 0, never) })
	})
}

// A worker treats its first item and the others apart. The hook must see all of them.
func TestForEachHookSeesEachItem(t *testing.T) {
	const items = 50
	var calls atomic.Int64
	once := func(context.Context, int) error { calls.Add(1); return nil }
	for name, hook := range map[string]func(saw *atomic.Int64) *tick.Hook{
		"only TaskStart": func(saw *atomic.Int64) *tick.Hook {
			return &tick.Hook{TaskStart: func(ctx context.Context, _ tick.TaskInfo) context.Context { saw.Add(1); return ctx }}
		},
		"only TaskEnd": func(saw *atomic.Int64) *tick.Hook {
			return &tick.Hook{TaskEnd: func(context.Context, tick.TaskInfo, error) { saw.Add(1) }}
		},
	} {
		t.Run(name, func(t *testing.T) {
			var saw atomic.Int64
			calls.Store(0)
			ctx := tick.WithHook(t.Context(), hook(&saw))
			check.Nil(t, tick.ForEach(ctx, 2, "t", make([]int, items), once))
			check.Nil(t, tick.ForEachIndex(ctx, 2, "t", items, once))
			if saw.Load() != 2*items || calls.Load() != 2*items {
				t.Fatalf("the hook saw %d of %d calls, want %d", saw.Load(), calls.Load(), 2*items)
			}
		})
	}
}

func TestForEachAllocations(t *testing.T) {
	if trace.On {
		t.Skip("each recorded step allocates")
	}
	cost := func(n int) float64 {
		return testing.AllocsPerRun(100, func() {
			_ = tick.ForEachIndex(context.Background(), 1, "t", n, func(context.Context, int) error { return nil })
		})
	}
	if few, many := cost(1), cost(10_000); many > few {
		t.Fatalf("10000 items need %v allocations, and one needs %v", many, few)
	}
}
