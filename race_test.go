package tick_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

// raceSlow ends after d, or with its context. It counts the tasks that have
// ended in ended, so that a test can tell that Race waited for them.
func raceSlow(d time.Duration, v int, ended *atomic.Int32) func(context.Context) (int, error) {
	return func(ctx context.Context) (int, error) {
		defer ended.Add(1)
		select {
		case <-time.After(d):
			return v, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

func raceFail(d time.Duration, err error) func(context.Context) (int, error) {
	return func(context.Context) (int, error) { time.Sleep(d); return 0, err }
}

func TestRace(t *testing.T) {
	check.Bubble(t, "first success wins, losers are canceled and awaited", func(t *testing.T) {
		var ended atomic.Int32
		start := time.Now()
		got, err := tick.Race(context.Background(), 3, "r",
			raceSlow(time.Hour, 1, &ended), raceSlow(time.Second, 2, &ended), raceSlow(time.Minute, 3, &ended))
		check.Nil(t, err)
		if got != 2 {
			t.Fatalf("got %d, want 2", got)
		}
		if n := ended.Load(); n != 3 {
			t.Fatalf("%d tasks had ended when Race returned, want 3", n)
		}
		check.Elapsed(t, start, time.Second)
	})

	check.Bubble(t, "an early failure does not stop a later success", func(t *testing.T) {
		got, err := tick.Race(context.Background(), 2, "r", check.Failure(check.ErrBoom), check.After(time.Second))
		check.Nil(t, err)
		if got != 1 {
			t.Fatalf("got %d, want 1", got)
		}
	})

	check.Bubble(t, "every failure is joined, in the order of tasks", func(t *testing.T) {
		e0, e1, e2 := errors.New("e0"), errors.New("e1"), errors.New("e2")
		_, err := tick.Race(context.Background(), 3, "r",
			raceFail(3*time.Second, e0), raceFail(time.Second, e1), raceFail(2*time.Second, e2))
		check.Is(t, err, e0)
		check.Is(t, err, e1)
		check.Is(t, err, e2)
		if got, want := err.Error(), "e0\ne1\ne2"; got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	})

	check.Bubble(t, "ends the context of the tasks, also if all of them fail", func(t *testing.T) {
		var kept context.Context
		_, err := tick.Race(context.Background(), 1, "r", func(ctx context.Context) (int, error) {
			kept = ctx
			return 0, check.ErrBoom
		})
		check.Is(t, err, check.ErrBoom)
		check.Is(t, kept.Err(), context.Canceled)
	})

	check.Bubble(t, "one failure is returned as it is", func(t *testing.T) {
		_, err := tick.Race(context.Background(), 1, "r", check.Failure(check.ErrBoom))
		if err != check.ErrBoom {
			t.Fatalf("got %v, want the error itself", err)
		}
	})

	check.Bubble(t, "at most limit tasks run at once, in order", func(t *testing.T) {
		var running, highest atomic.Int32
		var mu sync.Mutex
		var order []int
		task := func(i int) func(context.Context) (int, error) {
			return func(context.Context) (int, error) {
				mu.Lock()
				order = append(order, i)
				mu.Unlock()
				n := running.Add(1)
				highest.Store(max(highest.Load(), n))
				time.Sleep(time.Second)
				running.Add(-1)
				return 0, check.ErrBoom
			}
		}
		_, err := tick.Race(context.Background(), 2, "r", task(0), task(1), task(2), task(3), task(4))
		check.Is(t, err, check.ErrBoom)
		if highest.Load() != 2 {
			t.Fatalf("%d tasks ran at once, want 2", highest.Load())
		}
		// Only the first two can start at the same time, and the last one
		// has to wait for two places.
		if len(order) != 5 || order[0]+order[1] != 1 || order[4] != 4 {
			t.Fatalf("tasks started in the order %v", order)
		}
	})

	check.Bubble(t, "a task that waits for a place never starts after a success", func(t *testing.T) {
		var started atomic.Int32
		task := func(ok bool) func(context.Context) (int, error) {
			return func(context.Context) (int, error) {
				started.Add(1)
				time.Sleep(time.Second)
				if ok {
					return 1, nil
				}
				return 0, check.ErrBoom
			}
		}
		got, err := tick.Race(context.Background(), 1, "r", task(true), task(false), task(false))
		check.Nil(t, err)
		if got != 1 || started.Load() != 1 {
			t.Fatalf("got %d with %d started, want 1 with 1", got, started.Load())
		}
	})

	check.Bubble(t, "a panic before a success cancels the rest at once", func(t *testing.T) {
		var ended atomic.Int32
		start := time.Now()
		_, err := tick.Race(context.Background(), 3, "r",
			raceSlow(time.Hour, 1, &ended),
			func(context.Context) (int, error) { time.Sleep(time.Second); panic("bug") },
			raceSlow(2*time.Second, 3, &ended))
		check.PanicError(t, err, "r[1]", "bug")
		check.NotIs(t, err, context.Canceled)
		if ended.Load() != 2 {
			t.Fatalf("%d tasks had ended, want 2", ended.Load())
		}
		check.Elapsed(t, start, time.Second)
	})

	check.Bubble(t, "a panic stops tasks that wait for a place", func(t *testing.T) {
		var started atomic.Int32
		task := func(context.Context) (int, error) { started.Add(1); panic("bug") }
		_, err := tick.Race(context.Background(), 1, "r", task, task, task)
		check.PanicError(t, err, "r[0]", "bug")
		if started.Load() != 1 {
			t.Fatalf("%d tasks started, want 1", started.Load())
		}
	})

	check.Bubble(t, "a panic of a loser after a success is reported", func(t *testing.T) {
		var r check.Reports
		ctx := tick.WithHook(context.Background(), r.Hook())
		got, err := tick.Race(ctx, 2, "r",
			check.After(time.Second),
			func(ctx context.Context) (int, error) {
				<-ctx.Done()
				panic("late")
			})
		check.Nil(t, err)
		if got != 1 {
			t.Fatalf("got %d, want 1", got)
		}
		if r.Count() != 1 {
			t.Fatalf("%d panics reported, want 1", r.Count())
		}
		if p := r.Panics()[0]; p.Task != "r[1]" || p.Value != "late" || len(p.Stack) == 0 {
			t.Fatalf("reported %v", p)
		}
	})

	check.Bubble(t, "a panic of a loser after a panic is reported", func(t *testing.T) {
		var r check.Reports
		ctx := tick.WithHook(context.Background(), r.Hook())
		_, err := tick.Race(ctx, 2, "r",
			check.Panicking("first"),
			func(ctx context.Context) (int, error) {
				<-ctx.Done()
				panic("second")
			})
		check.PanicError(t, err, "r[0]", "first")
		if r.Count() != 1 || r.Panics()[0].Value != "second" {
			t.Fatalf("reported %d panics, want the second one", r.Count())
		}
	})

	check.Bubble(t, "a panic of a loser is logged without a hook", func(t *testing.T) {
		l := check.CaptureLogs(t)
		_, err := tick.Race(context.Background(), 2, "r",
			check.After(time.Second),
			func(ctx context.Context) (int, error) {
				<-ctx.Done()
				panic("late")
			})
		check.Nil(t, err)
		if l.Count() != 1 {
			t.Fatalf("%d panics logged, want 1", l.Count())
		}
	})

	check.Bubble(t, "runtime.Goexit is a failure, not a success", func(t *testing.T) {
		goexit := func(context.Context) (int, error) { runtime.Goexit(); return 1, nil }
		_, err := tick.Race(context.Background(), 2, "r", goexit, goexit)
		check.Is(t, err, tick.ErrGoexit)

		got, err := tick.Race(context.Background(), 2, "r", goexit, check.After(time.Second))
		check.Nil(t, err)
		if got != 1 {
			t.Fatalf("got %d, want 1", got)
		}
	})

	check.Bubble(t, "the hook sees the name, a panic names the index", func(t *testing.T) {
		var names []string
		hook := &tick.Hook{TaskStart: func(ctx context.Context, task tick.TaskInfo) context.Context {
			names = append(names, task.Name)
			return ctx
		}}
		ctx := tick.WithHook(context.Background(), hook)
		_, err := tick.Race(ctx, 1, "pick", check.Failure(check.ErrBoom), check.Value(1))
		check.Nil(t, err)
		if fmt.Sprint(names) != "[pick pick]" {
			t.Fatalf("hook saw %v", names)
		}
	})

	check.Bubble(t, "the tasks see the values of the context", func(t *testing.T) {
		type key struct{}
		ctx := context.WithValue(context.Background(), key{}, "v")
		got, err := tick.Race(ctx, 1, "r", func(ctx context.Context) (string, error) {
			s, _ := ctx.Value(key{}).(string)
			return s, nil
		})
		check.Nil(t, err)
		if got != "v" {
			t.Fatalf("got %q", got)
		}
	})

	check.Bubble(t, "a context that has ended starts nothing", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(context.Background())
		cause := errors.New("stop")
		cancel(cause)
		var started atomic.Int32
		task := func(context.Context) (int, error) { started.Add(1); return 1, nil }
		_, err := tick.Race(ctx, 2, "r", task, task)
		check.Is(t, err, tick.ErrNotStarted)
		check.Is(t, err, context.Canceled)
		check.Is(t, err, cause)
		if started.Load() != 0 {
			t.Fatalf("%d tasks started, want 0", started.Load())
		}
	})

	check.Bubble(t, "a context that ends midway matches its error and cause", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(context.Background())
		cause := errors.New("stop")
		go func() { time.Sleep(time.Second); cancel(cause) }()
		// The first task ignores the context, so its error does not match it.
		_, err := tick.Race(ctx, 1, "r",
			func(context.Context) (int, error) { time.Sleep(2 * time.Second); return 0, check.ErrBoom },
			check.Value(1))
		check.Is(t, err, check.ErrBoom)
		check.Is(t, err, context.Canceled)
		check.Is(t, err, cause)
		check.NotIs(t, err, tick.ErrNotStarted) // the first one ran
	})

	check.Bubble(t, "a deadline matches DeadlineExceeded", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := tick.Race(ctx, 2, "r", check.UntilCanceled, check.UntilCanceled)
		check.Is(t, err, context.DeadlineExceeded)
	})

	check.Bubble(t, "a success that comes with the end of the context is kept", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		got, err := tick.Race(ctx, 1, "r", func(context.Context) (int, error) { cancel(); return 7, nil })
		check.Nil(t, err)
		if got != 7 {
			t.Fatalf("got %d, want 7", got)
		}
	})

	t.Run("misuse panics", func(t *testing.T) {
		check.Panics(t, func() { _, _ = tick.Race(context.Background(), 0, "r", check.Value(1)) })
		check.Panics(t, func() { _, _ = tick.Race[int](context.Background(), 1, "r") })
	})

	check.Bubble(t, "mixed outcomes", func(t *testing.T) {
		for round := range 50 {
			ctx, cancel := context.WithCancel(context.Background())
			var r check.Reports
			ctx = tick.WithHook(ctx, r.Hook())
			tasks := []func(context.Context) (int, error){
				check.Failure(check.ErrBoom),
				func(context.Context) (int, error) { runtime.Goexit(); return 0, nil },
				check.After(time.Duration(round%5) * time.Second),
				func(ctx context.Context) (int, error) { <-ctx.Done(); panic("late") },
				check.Panicking("early"),
				check.UntilCanceled,
				func(context.Context) (int, error) { cancel(); return 9, nil },
			}
			got, err := tick.Race(ctx, tick.Limit(1+round%4), "mix", tasks...)
			switch {
			case err == nil && got == 0:
				t.Fatalf("round %d: a success of 0", round)
			case err != nil:
				if _, ok := errors.AsType[*tick.PanicError](err); !ok {
					check.Is(t, err, check.ErrBoom)
				}
			}
			cancel()
		}
	})
}

func TestRaceDecidesOnce(t *testing.T) {
	// stubborn succeeds, but only after another task has decided the race.
	stubborn := func(ctx context.Context) (int, error) { <-ctx.Done(); return 2, nil }
	check.Bubble(t, "a success after the first one is dropped", func(t *testing.T) {
		got, err := tick.Race(t.Context(), 2, "r", stubborn, func(context.Context) (int, error) { time.Sleep(time.Second); return 1, nil })
		check.Nil(t, err)
		if got != 1 {
			t.Fatalf("got %d, want 1", got)
		}
	})
	check.Bubble(t, "a success after a panic is dropped", func(t *testing.T) {
		_, err := tick.Race(t.Context(), 2, "r", stubborn, func(context.Context) (int, error) { time.Sleep(time.Second); panic("p") })
		check.PanicError(t, err, "r[1]", "p")
	})
}

func TestRacePanicBesideARefusal(t *testing.T) {
	check.Bubble(t, "does not match ErrNotStarted", func(t *testing.T) {
		hook := &tick.Hook{TaskEnd: func(_ context.Context, _ tick.TaskInfo, err error) {
			if errors.Is(err, tick.ErrNotStarted) {
				panic("hook")
			}
		}}
		_, err := tick.Race(tick.WithHook(t.Context(), hook), 2, "r", check.UntilCanceled, func(context.Context) (int, error) {
			synctest.Wait()
			return 0, tick.ErrNotStarted
		})
		check.PanicError(t, err, "r[1]", "hook")
		check.NotIs(t, err, tick.ErrNotStarted)
	})
}

func ExampleRace() {
	// Ask two replicas, and use the first answer. The slower one is canceled.
	slow := func(ctx context.Context) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}
	fast := func(context.Context) (string, error) { return "from replica b", nil }

	answer, err := tick.Race(context.Background(), 2, "replica", slow, fast)
	fmt.Println(answer, err)
	// Output: from replica b <nil>
}
