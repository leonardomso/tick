package core_test

import (
	"context"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

func TestHookStartPanic(t *testing.T) {
	check.Bubble(t, "fails the task, which has no TaskEnd", func(t *testing.T) {
		hook := &tick.Hook{
			TaskStart: func(context.Context, tick.TaskInfo) context.Context { panic("start") },
			TaskEnd:   func(context.Context, tick.TaskInfo, error) { t.Error("TaskEnd without a start") },
		}
		_, err := tick.Map(tick.WithHook(t.Context(), hook), 1, "m", []int{1}, func(context.Context, int) (int, error) {
			t.Error("ran")
			return 0, nil
		})
		check.PanicError(t, err, "m[0]", "start")
	})
}

func TestHook(t *testing.T) {
	type key struct{}

	check.Bubble(t, "sees start and end, and passes its context on", func(t *testing.T) {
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
		_, err := tick.RunAll(tick.WithHook(t.Context(), hook), 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			v, err := g.Go("ok", func(ctx context.Context) (any, error) { return ctx.Value(key{}), nil }).Wait()
			if v != "ok" || err != nil {
				t.Errorf("got %v, %v", v, err)
			}
			g.Go("bad", check.Failure(check.ErrBoom))
			// A nested group inherits the hook.
			g.Go("outer", func(ctx context.Context) (int, error) {
				return tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (int, error) { return g.Go("inner", check.Value(1)).Wait() })
			})
			g.Go("exit", func(context.Context) (check.None, error) { runtime.Goexit(); return check.None{}, nil })
			g.Go("panic", check.Panicking("p"))
			return check.None{}, nil
		})
		check.Is(t, err, check.ErrBoom)
		if len(ends) != 6 || ends["ok"] != nil || ends["inner"] != nil {
			t.Fatalf("got %v", ends)
		}
		check.Is(t, ends["bad"], check.ErrBoom)
		check.Is(t, ends["exit"], tick.ErrGoexit)
		check.PanicError(t, ends["panic"], "panic", "p")
	})

	check.Bubble(t, "sees each item of a Map once", func(t *testing.T) {
		var n atomic.Int64
		hook := &tick.Hook{TaskEnd: func(context.Context, tick.TaskInfo, error) { n.Add(1) }}
		_, err := tick.Map(tick.WithHook(t.Context(), hook), 2, "m", make([]int, 7), func(context.Context, int) (int, error) { return 0, nil })
		check.Nil(t, err)
		if n.Load() != 7 {
			t.Fatalf("got %d", n.Load())
		}
	})

	check.Bubble(t, "a panic in it fails the task", func(t *testing.T) {
		for _, hook := range []*tick.Hook{
			{TaskStart: func(context.Context, tick.TaskInfo) context.Context { panic("h") }},
			{TaskEnd: func(context.Context, tick.TaskInfo, error) { panic("h") }},
		} {
			_, err := tick.Run(tick.WithHook(t.Context(), hook), 1, func(_ context.Context, g *tick.Group) (int, error) {
				return g.Go("t", check.Value(1)).Wait()
			})
			check.PanicError(t, err, "t", "h")
		}
	})

	check.Bubble(t, "nil removes it", func(t *testing.T) {
		ctx := tick.WithHook(t.Context(), &tick.Hook{TaskEnd: func(context.Context, tick.TaskInfo, error) { t.Error("called") }})
		_, err := tick.Run(tick.WithHook(ctx, nil), 1, func(_ context.Context, g *tick.Group) (int, error) { return g.Go("t", check.Value(1)).Wait() })
		check.Nil(t, err)
	})
}

func TestGoexitWithPanicInTaskEnd(t *testing.T) {
	ctxWith := func(t *testing.T) context.Context {
		return tick.WithHook(t.Context(), &tick.Hook{TaskEnd: func(context.Context, tick.TaskInfo, error) { panic("end") }})
	}
	check.Bubble(t, "Map returns both, with the index", func(t *testing.T) {
		_, err := tick.Map(ctxWith(t), 1, "m", []int{1}, func(context.Context, int) (int, error) { runtime.Goexit(); return 0, nil })
		check.Is(t, err, tick.ErrGoexit)
		check.PanicError(t, err, "m[0]", "end")
		if !strings.Contains(err.Error(), `runtime.Goexit: "m[0]"`) {
			t.Fatalf("got %q", err)
		}
	})
	check.Bubble(t, "Loop returns both", func(t *testing.T) {
		_, err := tick.RunAll(ctxWith(t), 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			tick.Loop(g, "l", tick.RestartPolicy{MaxPanics: 5}, func(context.Context) error { runtime.Goexit(); return nil })
			return check.None{}, nil
		})
		check.PanicError(t, err, "l", "end")
		if n := strings.Count(err.Error(), tick.ErrGoexit.Error()); n != 1 {
			t.Fatalf("Goexit is in the error %d times: %q", n, err)
		}
	})
}
