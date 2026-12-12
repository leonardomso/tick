package group_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/trace"
)

func TestCollect(t *testing.T) {
	check.Bubble(t, "keeps the order and the limit", func(t *testing.T) {
		start := time.Now()
		got, err := tick.Collect(t.Context(), 2, func(_ context.Context, c *tick.Collector[int]) error {
			for n := range 4 {
				c.Go("sleep", func(context.Context) (int, error) {
					time.Sleep(time.Duration(4-n) * time.Second)
					return n, nil
				})
			}
			return nil
		})
		check.Nil(t, err)
		if !slices.Equal(got, []int{0, 1, 2, 3}) {
			t.Fatalf("got %v", got)
		}
		check.Elapsed(t, start, 5*time.Second) // 4 and 3, and then 2 after 3, and 1 after 4
	})

	check.Bubble(t, "without tasks the result is empty and not nil", func(t *testing.T) {
		got, err := tick.Collect(t.Context(), 1, func(context.Context, *tick.Collector[int]) error { return nil })
		check.Nil(t, err)
		if got == nil || len(got) != 0 {
			t.Fatalf("got %#v", got)
		}
	})

	check.Bubble(t, "a failure stops the rest, also the body", func(t *testing.T) {
		var late atomic.Int64
		got, err := tick.Collect(t.Context(), 3, func(ctx context.Context, c *tick.Collector[int]) error {
			c.Go("good", check.Value(1))
			c.Go("bad", func(context.Context) (int, error) { time.Sleep(time.Second); return 0, check.ErrBoom })
			c.Go("waits", check.UntilCanceled)
			<-ctx.Done()
			check.Is(t, context.Cause(ctx), check.ErrBoom)
			c.Go("late", func(context.Context) (int, error) { late.Add(1); return 0, nil })
			return nil
		})
		if err != check.ErrBoom || got != nil || late.Load() != 0 {
			t.Fatalf("got %v, %v and %d late tasks", got, err, late.Load())
		}
	})

	check.Bubble(t, "a failure frees a Go that waits for a slot", func(t *testing.T) {
		var late atomic.Int64
		_, err := tick.Collect(t.Context(), 1, func(_ context.Context, c *tick.Collector[int]) error {
			c.Go("bad", func(context.Context) (int, error) { time.Sleep(time.Second); return 0, check.ErrBoom })
			for range 3 {
				c.Go("late", func(context.Context) (int, error) { late.Add(1); return 0, nil })
			}
			return nil
		})
		if err != check.ErrBoom || late.Load() != 0 {
			t.Fatalf("got %v and %d late tasks", err, late.Load())
		}
	})

	check.Bubble(t, "an error of the body cancels the tasks", func(t *testing.T) {
		got, err := tick.Collect(t.Context(), 2, func(_ context.Context, c *tick.Collector[int]) error {
			c.Go("waits", check.UntilCanceled)
			synctest.Wait()
			return check.ErrBoom
		})
		if err != check.ErrBoom || got != nil {
			t.Fatalf("got %v, %v", got, err)
		}
	})

	check.Bubble(t, "a cancel of the caller cuts the work", func(t *testing.T) {
		ctx, cancel := context.WithTimeoutCause(t.Context(), time.Second, check.ErrBoom)
		defer cancel()
		got, err := tick.Collect(ctx, 1, func(_ context.Context, c *tick.Collector[int]) error {
			c.Go("waits", check.UntilCanceled)
			c.Go("never", check.Value(1))
			return nil
		})
		check.Is(t, err, context.DeadlineExceeded)
		check.Is(t, err, check.ErrBoom)
		if got != nil {
			t.Fatalf("got %v", got)
		}
	})

	check.Bubble(t, "a context that has ended starts nothing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := tick.Collect(ctx, 1, func(_ context.Context, c *tick.Collector[int]) error {
			c.Go("never", func(context.Context) (int, error) { t.Error("started"); return 0, nil })
			return nil
		})
		check.Is(t, err, context.Canceled)
	})

	check.Bubble(t, "a cancel after all work is no error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		got, err := tick.Collect(ctx, 1, func(_ context.Context, c *tick.Collector[int]) error {
			c.Go("done", check.Value(7))
			synctest.Wait()
			cancel()
			return nil
		})
		check.Nil(t, err)
		if !slices.Equal(got, []int{7}) {
			t.Fatalf("got %v", got)
		}
	})
}

func TestCollectEndsBadly(t *testing.T) {
	check.Bubble(t, "a panic of a task", func(t *testing.T) {
		_, err := tick.Collect(t.Context(), 2, func(_ context.Context, c *tick.Collector[int]) error {
			c.Go("waits", check.UntilCanceled)
			c.Go("bad", check.Panicking("p"))
			return nil
		})
		check.PanicError(t, err, "bad", "p")
	})
	check.Bubble(t, "a panic of the body", func(t *testing.T) {
		_, err := tick.Collect(t.Context(), 2, func(_ context.Context, c *tick.Collector[int]) error {
			c.Go("waits", check.UntilCanceled)
			panic("p")
		})
		check.PanicError(t, err, "Collect", "p")
	})
	check.Bubble(t, "a task without a function", func(t *testing.T) {
		_, err := tick.Collect(t.Context(), 1, func(_ context.Context, c *tick.Collector[int]) error {
			c.Go("nil", nil)
			return nil
		})
		if _, ok := errors.AsType[*tick.PanicError](err); !ok {
			t.Fatalf("got %v", err)
		}
	})
	check.Bubble(t, "Goexit of a task, with more tasks than slots", func(t *testing.T) {
		_, err := tick.Collect(t.Context(), 1, func(_ context.Context, c *tick.Collector[int]) error {
			c.Go("exit", func(context.Context) (int, error) { runtime.Goexit(); return 0, nil })
			c.Go("next", check.Value(1))
			return nil
		})
		check.Is(t, err, tick.ErrGoexit)
	})
	check.Bubble(t, "Goexit of the body waits for the tasks", func(t *testing.T) {
		var ended atomic.Bool
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = tick.Collect(t.Context(), 1, func(_ context.Context, c *tick.Collector[int]) error {
				c.Go("waits", func(ctx context.Context) (int, error) { <-ctx.Done(); ended.Store(true); return 0, ctx.Err() })
				synctest.Wait()
				runtime.Goexit()
				return nil
			})
			t.Error("returned")
		}()
		<-done
		if !ended.Load() {
			t.Fatal("did not wait")
		}
	})
	t.Run("a limit of 0", func(t *testing.T) {
		check.Panics(t, func() {
			_, _ = tick.Collect(t.Context(), 0, func(context.Context, *tick.Collector[int]) error { return nil })
		})
	})
	t.Run("a Go that comes too late", func(t *testing.T) {
		var kept *tick.Collector[int]
		got, err := tick.Collect(t.Context(), 1, func(_ context.Context, c *tick.Collector[int]) error {
			kept = c
			c.Go("one", check.Value(1))
			return nil
		})
		check.Nil(t, err)
		check.Panics(t, func() { kept.Go("late", check.Value(2)) })
		if !slices.Equal(got, []int{1}) {
			t.Fatalf("got %v", got)
		}
	})
}

// The calls of one goroutine keep their order, also if others call Go too.
func TestCollectFromManyGoroutines(t *testing.T) {
	const callers, each = 8, 50
	got, err := tick.Collect(t.Context(), 4, func(_ context.Context, c *tick.Collector[[2]int]) error {
		var wg sync.WaitGroup
		for caller := range callers {
			wg.Go(func() {
				for n := range each {
					c.Go("t", func(context.Context) ([2]int, error) { return [2]int{caller, n}, nil })
				}
			})
		}
		wg.Wait()
		return nil
	})
	check.Nil(t, err)
	if len(got) != callers*each {
		t.Fatalf("got %d results", len(got))
	}
	var next [callers]int
	for _, r := range got {
		if r[1] != next[r[0]] {
			t.Fatalf("caller %d: got %d, want %d", r[0], r[1], next[r[0]])
		}
		next[r[0]]++
	}
}

func TestCollectFromATask(t *testing.T) {
	check.Bubble(t, "a task adds a task after the body has returned", func(t *testing.T) {
		got, err := tick.Collect(t.Context(), 2, func(_ context.Context, c *tick.Collector[string]) error {
			c.Go("outer", func(context.Context) (string, error) {
				time.Sleep(time.Second)
				c.Go("inner", check.Value("inner"))
				return "outer", nil
			})
			return nil
		})
		check.Nil(t, err)
		if !slices.Equal(got, []string{"outer", "inner"}) {
			t.Fatalf("got %v", got)
		}
	})
}

func TestCollectHook(t *testing.T) {
	var started, ended []string
	hook := &tick.Hook{
		TaskStart: func(ctx context.Context, task tick.TaskInfo) context.Context {
			started = append(started, task.Name)
			return ctx
		},
		TaskEnd: func(_ context.Context, task tick.TaskInfo, err error) {
			ended = append(ended, fmt.Sprint(task.Name, " ", err))
		},
	}
	_, err := tick.Collect(tick.WithHook(t.Context(), hook), 1, func(_ context.Context, c *tick.Collector[int]) error {
		c.Go("a", check.Value(1))
		c.Go("b", check.Failure(check.ErrBoom))
		return nil
	})
	check.Is(t, err, check.ErrBoom)
	if !slices.Equal(started, []string{"a", "b"}) || !slices.Equal(ended, []string{"a <nil>", "b boom"}) {
		t.Fatalf("got %v and %v", started, ended)
	}
}

func TestCollectAllocations(t *testing.T) {
	if trace.On {
		t.Skip("to record the steps needs memory")
	}
	cost := func(tasks int) float64 {
		return testing.AllocsPerRun(200, func() {
			_, _ = tick.Collect(context.Background(), 4, func(_ context.Context, c *tick.Collector[int]) error {
				for range tasks {
					c.Go("t", one)
				}
				return nil
			})
		})
	}
	if few, many := cost(10), cost(1010); many-few > 1030 { // some Go calls have to wait for the first time
		t.Fatalf("1000 more tasks cost %v allocations", many-few)
	}
}

func one(context.Context) (int, error) { return 1, nil }
