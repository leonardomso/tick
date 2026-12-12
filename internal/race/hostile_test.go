package race_test

import (
	"context"
	"errors"
	"math"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

func goexitTask(context.Context) (int, error) { runtime.Goexit(); return 0, nil }

func TestRaceLimits(t *testing.T) {
	check.Bubble(t, "1 tries the tasks in order", func(t *testing.T) {
		var order []int
		tasks := make([]func(context.Context) (int, error), 100)
		for i := range tasks {
			tasks[i] = func(context.Context) (int, error) {
				order = append(order, i) // no lock: the race detector checks that only one task runs
				if i == 60 {
					return i, nil
				}
				return 0, check.ErrBoom
			}
		}
		got, err := tick.Race(t.Context(), 1, "r", tasks...)
		check.Nil(t, err)
		if got != 60 || len(order) != 61 {
			t.Fatalf("got %d after %d tasks", got, len(order))
		}
	})
	check.Bubble(t, "the largest int costs nothing", func(t *testing.T) {
		got, err := tick.Race(t.Context(), math.MaxInt, "r", check.Failure(check.ErrBoom), check.After(time.Second))
		check.Nil(t, err)
		if got != 1 {
			t.Fatalf("got %d", got)
		}
	})
	check.Bubble(t, "a slot is free again after each way to fail", func(t *testing.T) {
		got, err := tick.Race(t.Context(), 1, "r", goexitTask, check.Failure(check.ErrBoom), check.Failure(tick.ErrNotStarted), check.Value(4))
		check.Nil(t, err)
		if got != 4 {
			t.Fatalf("got %d", got)
		}
	})
	check.Bubble(t, "a nil task is a panic of that task", func(t *testing.T) {
		_, err := tick.Race(t.Context(), 2, "r", check.UntilCanceled, nil)
		panicked, ok := errors.AsType[*tick.PanicError](err)
		if !ok || panicked.Task != "r[1]" {
			t.Fatalf("got %v", err)
		}
	})
}

func TestRaceHooksThatFail(t *testing.T) {
	for end, fail := range map[string]func(){"panic": func() { panic("hook") }, "goexit": runtime.Goexit} {
		check.Bubble(t, "TaskStart "+end, func(t *testing.T) {
			ran := false
			hook := &tick.Hook{TaskStart: func(ctx context.Context, _ tick.TaskInfo) context.Context { fail(); return ctx }}
			_, err := tick.Race(tick.WithHook(t.Context(), hook), 1, "r", func(context.Context) (int, error) { ran = true; return 1, nil })
			if end == "panic" {
				check.PanicError(t, err, "r[0]", "hook")
			} else {
				check.Is(t, err, tick.ErrGoexit)
			}
			if ran {
				t.Fatal("the task ran although its hook failed")
			}
		})
		check.Bubble(t, "TaskEnd "+end+" is no success", func(t *testing.T) {
			hook := &tick.Hook{TaskEnd: func(context.Context, tick.TaskInfo, error) { fail() }}
			_, err := tick.Race(tick.WithHook(t.Context(), hook), 1, "r", check.Value(1))
			if end == "panic" {
				check.PanicError(t, err, "r[0]", "hook")
			} else {
				check.Is(t, err, tick.ErrGoexit)
			}
		})
		check.Bubble(t, "Panicked "+end+" of each loser", func(t *testing.T) {
			logs := check.CaptureLogs(t)
			var calls atomic.Int32
			hook := &tick.Hook{Panicked: func(context.Context, *tick.PanicError) { calls.Add(1); fail() }}
			late := func(ctx context.Context) (int, error) { <-ctx.Done(); panic("late") }
			got, err := tick.Race(tick.WithHook(t.Context(), hook), 4, "r", late, check.After(time.Second), late, late)
			check.Nil(t, err)
			if got != 1 || calls.Load() != 3 {
				t.Fatalf("got %d, and Panicked was called %d times", got, calls.Load())
			}
			if end == "panic" && logs.Count() != 6 { // each late panic, and that of Panicked
				t.Fatalf("logged %d panics, want 6", logs.Count())
			}
		})
	}
}

func TestRaceCancelAtEachMoment(t *testing.T) {
	// Three tasks fail after 1, 2 and 3 seconds, two at a time. They ignore the
	// cancel. So the last one ends at 4 seconds.
	task := func(d int) func(context.Context) (int, error) {
		return raceFail(time.Duration(d)*time.Second, check.ErrBoom)
	}
	check.Bubble(t, "is in the error only if it cut something", func(t *testing.T) {
		for half := range 11 {
			ctx, cancel := context.WithTimeout(t.Context(), time.Duration(half)*500*time.Millisecond)
			_, err := tick.Race(ctx, 2, "r", task(1), task(2), task(3))
			switch {
			case half == 0:
				check.Is(t, err, tick.ErrNotStarted)
				check.Is(t, err, context.DeadlineExceeded)
			case half < 8:
				check.Is(t, err, check.ErrBoom)
				check.Is(t, err, context.DeadlineExceeded)
				check.NotIs(t, err, tick.ErrNotStarted)
			case half > 8: // at 8 both orders are right
				check.Is(t, err, check.ErrBoom)
				check.NotIs(t, err, context.DeadlineExceeded)
			}
			cancel()
		}
	})
	check.Bubble(t, "a task that ignores it can still win", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		got, err := tick.Race(ctx, 1, "r", check.After(time.Minute), check.Value(5))
		check.Nil(t, err)
		if got != 1 {
			t.Fatalf("got %d", got)
		}
	})
}

// Tasks that end at the same moment come in a random order. What the caller
// gets must fit to one of the orders, and no panic may be lost.
func TestRaceAtTheSameMoment(t *testing.T) {
	check.Bubble(t, "a success, a panic and a cancel", func(t *testing.T) {
		for range 300 {
			var r check.Reports
			ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), r.Hook()))
			start := make(chan struct{})
			at := func(f func(context.Context) (int, error)) func(context.Context) (int, error) {
				return func(ctx context.Context) (int, error) { <-start; return f(ctx) }
			}
			go func() { synctest.Wait(); go close(start); go cancel() }()
			got, err := tick.Race(ctx, 4, "r",
				at(check.Value(7)), at(check.Panicking("a")), at(check.Panicking("b")), at(goexitTask))
			panics := r.Count()
			if err != nil {
				if _, ok := errors.AsType[*tick.PanicError](err); !ok {
					t.Fatalf("got %v, want a success or a panic", err)
				}
				panics++
			} else if got != 7 {
				t.Fatalf("got %d, want 7", got)
			}
			if panics != 2 {
				t.Fatalf("%d panics were returned or reported, want 2", panics)
			}
		}
	})
	// A real clock, so that the tasks really run at the same time.
	t.Run("on several CPUs", func(t *testing.T) {
		for range 3000 {
			var r check.Reports
			ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), r.Hook()))
			go cancel()
			got, err := tick.Race(ctx, 3, "r", check.Value(7), check.Panicking("a"), goexitTask)
			_, returned := errors.AsType[*tick.PanicError](err)
			switch {
			case err == nil && got != 7:
				t.Fatalf("got %d, want 7", got)
			case err != nil && !returned:
				check.Is(t, err, context.Canceled) // some task did not start
			case returned && r.Count() != 0:
				t.Fatal("a panic was returned and reported")
			}
		}
	})
}

func TestRaceInARace(t *testing.T) {
	check.Bubble(t, "passes on a panic once, and stops all", func(t *testing.T) {
		var r check.Reports
		var ended atomic.Int32
		inner := func(ctx context.Context) (int, error) {
			return tick.Race(ctx, 2, "inner", raceSlow(time.Hour, 1, &ended), func(context.Context) (int, error) {
				time.Sleep(time.Second)
				panic("p")
			})
		}
		start := time.Now()
		_, err := tick.Race(tick.WithHook(t.Context(), r.Hook()), 2, "outer", inner, raceSlow(time.Hour, 1, &ended))
		check.PanicError(t, err, "inner[1]", "p")
		check.Elapsed(t, start, time.Second)
		if r.Count() != 0 || ended.Load() != 2 {
			t.Fatalf("%d panics reported, %d tasks ended", r.Count(), ended.Load())
		}
	})
}
