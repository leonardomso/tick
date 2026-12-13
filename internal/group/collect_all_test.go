package group_test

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

// goAll starts the tasks, and returns err.
func goAll(err error, tasks ...func(context.Context) (int, error)) func(context.Context, *tick.Collector[int]) error {
	return func(_ context.Context, c *tick.Collector[int]) error {
		for i, f := range tasks {
			c.Go(fmt.Sprint("t", i), f)
		}
		return err
	}
}

func TestCollectAll(t *testing.T) {
	check.Bubble(t, "an error cancels nothing, and the order is that of the calls", func(t *testing.T) {
		start := time.Now()
		errBody := errors.New("body")
		got, err := tick.CollectAll(t.Context(), 4, goAll(errBody,
			check.After(3*time.Second),
			func(context.Context) (int, error) { time.Sleep(time.Second); return 7, check.ErrBoom },
			func(ctx context.Context) (int, error) { time.Sleep(2 * time.Second); return 9, ctx.Err() },
		))
		check.Elapsed(t, start, 3*time.Second)
		want := []tick.Result[int]{{Value: 1}, {Value: 7, Err: check.ErrBoom}, {Value: 9}}
		if !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
		check.Is(t, err, check.ErrBoom)
		check.Is(t, err, errBody)
	})
	check.Bubble(t, "an error does not end the context of the body, nor later tasks", func(t *testing.T) {
		got, err := tick.CollectAll(t.Context(), 1, func(ctx context.Context, c *tick.Collector[int]) error {
			c.Go("bad", check.Failure(check.ErrBoom))
			synctest.Wait()
			check.Nil(t, ctx.Err())
			c.Go("good", check.Value(2))
			return nil
		})
		if err != check.ErrBoom || !slices.Equal(got, []tick.Result[int]{{Err: check.ErrBoom}, {Value: 2}}) {
			t.Fatalf("got %v, %v", got, err)
		}
	})
	check.Bubble(t, "without tasks or failures", func(t *testing.T) {
		got, err := tick.CollectAll(t.Context(), 1, goAll(nil))
		check.Nil(t, err)
		if got == nil || len(got) != 0 {
			t.Fatalf("got %#v", got)
		}
		got, err = tick.CollectAll(t.Context(), tick.NoLimit, goAll(nil, check.Value(1), check.Value(2)))
		check.Nil(t, err)
		if !slices.Equal(got, []tick.Result[int]{{Value: 1}, {Value: 2}}) {
			t.Fatalf("got %v", got)
		}
	})
	t.Run("a limit of 0", func(t *testing.T) {
		check.Panics(t, func() { _, _ = tick.CollectAll(t.Context(), 0, goAll(nil)) })
	})
}

// cut fails the test unless r is of a task that never ran, because of target.
func cut(t *testing.T, r tick.Result[int], target error) {
	t.Helper()
	check.Is(t, r.Err, tick.ErrNotStarted)
	check.Is(t, r.Err, context.Canceled)
	check.Is(t, r.Err, target)
	if r.Value != 0 {
		t.Errorf("got the value %d of a task that never ran", r.Value)
	}
}

func TestCollectAllEndsBadly(t *testing.T) {
	check.Bubble(t, "a panic cancels at once", func(t *testing.T) {
		start := time.Now()
		got, err := tick.CollectAll(t.Context(), 2, goAll(nil,
			check.UntilCanceled,
			func(context.Context) (int, error) { time.Sleep(time.Second); panic("p") },
			check.Value(1), check.Value(2)))
		check.Elapsed(t, start, time.Second)
		check.PanicError(t, err, "t1", "p")
		if len(got) != 4 {
			t.Fatalf("got %v", got)
		}
		check.PanicError(t, got[1].Err, "t1", "p")
		check.Is(t, got[0].Err, context.Canceled)
		check.NotIs(t, got[0].Err, tick.ErrNotStarted)
		cut(t, got[2], got[1].Err)
		cut(t, got[3], got[1].Err)
	})
	check.Bubble(t, "a panic of the body keeps the results", func(t *testing.T) {
		got, err := tick.CollectAll(t.Context(), 2, func(_ context.Context, c *tick.Collector[int]) error {
			c.Go("one", check.Value(1))
			c.Go("waits", check.UntilCanceled)
			synctest.Wait()
			panic("p")
		})
		check.PanicError(t, err, "CollectAll", "p")
		if len(got) != 2 || got[0] != (tick.Result[int]{Value: 1}) {
			t.Fatalf("got %v", got)
		}
		check.Is(t, got[1].Err, context.Canceled)
	})
	check.Bubble(t, "Goexit is a failure, and cancels nothing", func(t *testing.T) {
		got, err := tick.CollectAll(t.Context(), 1, goAll(nil,
			func(context.Context) (int, error) { runtime.Goexit(); return 0, nil }, check.Value(1)))
		check.Is(t, err, tick.ErrGoexit)
		check.Is(t, got[0].Err, tick.ErrGoexit)
		if got[1] != (tick.Result[int]{Value: 1}) {
			t.Fatalf("got %v", got)
		}
	})
	check.Bubble(t, "a method of an error panics", func(t *testing.T) {
		for _, method := range []string{"Is", "As", "Unwrap"} {
			got, err := tick.CollectAll(t.Context(), 1, goAll(nil, check.Failure(&brokenError{method})))
			check.PanicError(t, err, "t0", "broken "+method)
			check.PanicError(t, got[0].Err, "t0", "broken "+method)
			_, err = tick.CollectAll(t.Context(), 1, goAll(&brokenError{method}))
			check.PanicError(t, err, "CollectAll", "broken "+method)
		}
	})
	check.Bubble(t, "a task and a body without a function", func(t *testing.T) {
		got, err := tick.CollectAll(t.Context(), 1, goAll(nil, nil))
		p, ok := errors.AsType[*tick.PanicError](err)
		if !ok || p.Task != "t0" || got[0].Err != err {
			t.Fatalf("got %v, %v", got, err)
		}
		got, err = tick.CollectAll[int](t.Context(), 1, nil)
		if p, ok := errors.AsType[*tick.PanicError](err); !ok || p.Task != "CollectAll" || len(got) != 0 {
			t.Fatalf("got %v, %v", got, err)
		}
	})
}

func TestCollectAllCancel(t *testing.T) {
	check.Bubble(t, "before the start", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(check.ErrBoom)
		never := func(context.Context) (int, error) { t.Error("ran"); return 0, nil }
		got, err := tick.CollectAll(ctx, 1, goAll(nil, never, never))
		if len(got) != 2 {
			t.Fatalf("got %v", got)
		}
		for _, r := range got {
			cut(t, r, check.ErrBoom)
		}
		check.Is(t, err, context.Canceled)
		check.Is(t, err, check.ErrBoom)
	})
	check.Bubble(t, "while a Go waits for a slot", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		time.AfterFunc(2*time.Second, func() { cancel(check.ErrBoom) })
		got, err := tick.CollectAll(ctx, 1, goAll(nil, check.After(time.Second), check.After(9*time.Second), check.Value(1)))
		if len(got) != 3 || got[0] != (tick.Result[int]{Value: 1}) || got[1] != (tick.Result[int]{Value: 1}) {
			t.Fatalf("got %v", got)
		}
		cut(t, got[2], check.ErrBoom)
		check.Is(t, err, check.ErrBoom)
		check.Is(t, err, context.Canceled)
	})
	check.Bubble(t, "after all work is no error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		_, err := tick.CollectAll(ctx, 1, func(_ context.Context, c *tick.Collector[int]) error {
			c.Go("done", check.Value(7))
			synctest.Wait()
			cancel()
			return nil
		})
		check.Nil(t, err)
	})
}

func TestCollectAllHook(t *testing.T) {
	for where, want := range map[string]int{"start": 0, "end": 1} {
		check.Bubble(t, "a panic in the hook at the "+where, func(t *testing.T) {
			var ran atomic.Int64
			hook := &tick.Hook{
				TaskStart: func(ctx context.Context, _ tick.TaskInfo) context.Context {
					if where == "start" {
						panic(where)
					}
					return ctx
				},
				TaskEnd: func(context.Context, tick.TaskInfo, error) {
					if where == "end" {
						panic(where)
					}
				},
			}
			got, err := tick.CollectAll(tick.WithHook(t.Context(), hook), 1,
				goAll(nil, func(context.Context) (int, error) { ran.Add(1); return 0, nil }))
			check.PanicError(t, err, "t0", where)
			if got[0].Err != err || int(ran.Load()) != want {
				t.Fatalf("got %v after %d calls", got, ran.Load())
			}
		})
	}
}

// endingCtx calls stop when a context that was made from it ends. That is after the
// tasks have ended, and before the results are read.
type endingCtx struct {
	context.Context

	stop func()
}

func (endingCtx) Value(any) any { return nil } // hides the parent, so that AfterFunc is used

func (c endingCtx) AfterFunc(func()) func() bool {
	return func() bool { c.stop(); return true }
}

func TestCollectSkipsACallThatCameTooLate(t *testing.T) {
	var kept *tick.Collector[int]
	late := 0
	ctx := endingCtx{Context: t.Context(), stop: func() {
		check.Panics(t, func() { kept.Go("late", check.Value(2)) })
		check.Panics(t, func() { kept.Go("late, without a function", nil) })
		late++
	}}
	body := func(_ context.Context, c *tick.Collector[int]) error {
		kept = c
		c.Go("one", check.Value(1))
		return nil
	}
	got, err := tick.Collect(ctx, 1, body)
	check.Nil(t, err)
	all, err := tick.CollectAll(ctx, 1, body)
	check.Nil(t, err)
	if late != 2 || !slices.Equal(got, []int{1}) || !slices.Equal(all, []tick.Result[int]{{Value: 1}}) {
		t.Fatalf("got %v and %v after %d late calls", got, all, late)
	}
}
