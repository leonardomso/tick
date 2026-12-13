package group_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

func TestScope(t *testing.T) {
	check.Bubble(t, "runs tasks from anywhere until Close", func(t *testing.T) {
		s := tick.Open(t.Context(), 2)
		n, err := s.Go("a", check.Value(7)).Wait()
		check.Nil(t, err)
		if n != 7 {
			t.Fatalf("got %d", n)
		}
		var done atomic.Int64
		for range 5 {
			s.Go("b", func(context.Context) (int, error) { time.Sleep(time.Second); done.Add(1); return 0, nil })
		}
		check.Nil(t, s.Close(t.Context()))
		if done.Load() != 5 {
			t.Fatalf("Close returned after %d tasks", done.Load())
		}
		check.Is(t, s.Context().Err(), context.Canceled) // the context is released
	})
	check.Bubble(t, "keeps the limit", func(t *testing.T) {
		s := tick.Open(t.Context(), 2)
		start := time.Now()
		for range 4 {
			s.Go("a", check.After(time.Second))
		}
		check.Nil(t, s.Close(t.Context()))
		check.Elapsed(t, start, 2*time.Second)
	})
	check.Bubble(t, "holds no goroutine while it has no task", func(t *testing.T) {
		s := tick.Open(t.Context(), 4)
		for range 4 {
			s.Go("a", check.After(time.Second))
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if stacks := allStacks(); strings.Contains(stacks, "(*Group).work") {
			t.Fatalf("a worker is left:\n%s", stacks)
		}
		check.Nil(t, s.Close(t.Context()))
	})
	check.Bubble(t, "a failure cancels, and Close returns each one", func(t *testing.T) {
		s := tick.Open(t.Context(), 3)
		s.Go("late", func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, errLate })
		s.Go("canceled", check.UntilCanceled)
		synctest.Wait()
		s.Go("first", check.Failure(check.ErrBoom))
		<-s.Context().Done()
		check.Is(t, context.Cause(s.Context()), check.ErrBoom)
		_, err := s.Go("after", check.Value(1)).Wait()
		check.Is(t, err, tick.ErrNotStarted)
		check.NotIs(t, err, tick.ErrClosed)
		err = s.Close(t.Context())
		check.Is(t, err, check.ErrBoom)
		check.Is(t, err, errLate)
		check.NotIs(t, err, context.Canceled)
		check.NotIs(t, err, tick.ErrNotStarted)
	})
	check.Bubble(t, "the end of the context of Open is an error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		s := tick.Open(ctx, 1)
		s.Go("a", check.UntilCanceled)
		synctest.Wait()
		cancel()
		check.Is(t, s.Close(t.Context()), context.Canceled)
	})
	check.Panics(t, func() { tick.Open(t.Context(), 0) })
}

func TestScopeCancel(t *testing.T) {
	check.Bubble(t, "is a normal end", func(t *testing.T) {
		s := tick.Open(t.Context(), 2)
		s.Go("a", check.UntilCanceled)
		calls := 0
		tick.Loop(s.Group(), "loop", tick.RestartPolicy{}, func(ctx context.Context) error {
			calls++
			time.Sleep(time.Second)
			return ctx.Err()
		})
		time.Sleep(2500 * time.Millisecond)
		s.Cancel()
		s.Cancel()
		check.Nil(t, s.Close(t.Context()))
		if calls != 3 {
			t.Fatalf("got %d calls", calls)
		}
	})
	check.Bubble(t, "keeps a failure beside the cancel", func(t *testing.T) {
		s := tick.Open(t.Context(), 1)
		s.Go("a", func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, errors.Join(ctx.Err(), errLate) })
		synctest.Wait()
		s.Cancel()
		err := s.Close(t.Context())
		check.Is(t, err, errLate)
		check.NotIs(t, err, context.Canceled)
	})
	check.Bubble(t, "a call of Go that waits for the limit is no failure", func(t *testing.T) {
		s := tick.Open(t.Context(), 1)
		s.Go("a", check.UntilCanceled)
		go func() {
			_, err := s.Go("b", check.Value(1)).Wait()
			check.Is(t, err, tick.ErrNotStarted)
		}()
		synctest.Wait()
		s.Cancel()
		check.Nil(t, s.Close(t.Context()))
	})
	check.Bubble(t, "after the end of the parent it hides nothing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		s := tick.Open(ctx, 1)
		s.Go("a", check.UntilCanceled)
		synctest.Wait()
		cancel()
		s.Cancel()
		check.Is(t, s.Close(t.Context()), context.Canceled)
	})
}

func TestScopeClose(t *testing.T) {
	check.Bubble(t, "refuses new tasks and says so", func(t *testing.T) {
		s := tick.Open(t.Context(), 1)
		check.Nil(t, s.Close(t.Context()))
		task := s.Go("late", func(context.Context) (int, error) { t.Error("ran"); return 0, nil })
		_, err := task.Wait()
		check.Is(t, err, tick.ErrNotStarted)
		check.Is(t, err, tick.ErrClosed)
		tick.Loop(s.Group(), "loop", tick.RestartPolicy{}, func(context.Context) error { t.Error("looped"); return nil })
		synctest.Wait()
		check.Nil(t, s.Close(t.Context()))
	})
	check.Bubble(t, "refuses a task of a task", func(t *testing.T) {
		s := tick.Open(t.Context(), 2)
		s.Go("outer", func(context.Context) (int, error) {
			time.Sleep(time.Second)
			_, err := s.Go("inner", check.Value(1)).Wait()
			check.Is(t, err, tick.ErrClosed)
			return 0, nil
		})
		check.Nil(t, s.Close(t.Context()))
	})
	check.Bubble(t, "runs the calls that already wait for the limit", func(t *testing.T) {
		s := tick.Open(t.Context(), 1)
		s.Go("a", check.After(time.Second))
		ran := false
		go func() { s.Go("b", func(context.Context) (int, error) { ran = true; return 0, nil }) }()
		synctest.Wait()
		check.Nil(t, s.Close(t.Context()))
		if !ran {
			t.Fatal("b did not run")
		}
	})
	check.Bubble(t, "cancels at its deadline, and still waits", func(t *testing.T) {
		s := tick.Open(t.Context(), 1)
		ended := false
		s.Go("a", func(ctx context.Context) (int, error) {
			<-ctx.Done()
			check.Is(t, context.Cause(ctx), tick.ErrClosed)
			check.Is(t, context.Cause(ctx), context.DeadlineExceeded)
			time.Sleep(time.Second)
			ended = true
			return 0, ctx.Err()
		})
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err := s.Close(ctx)
		check.Elapsed(t, start, 2*time.Second)
		check.Is(t, err, context.DeadlineExceeded)
		check.Is(t, err, tick.ErrClosed)
		if !ended {
			t.Fatal("did not wait")
		}
	})
	check.Bubble(t, "work that finished in spite of the deadline is no error", func(t *testing.T) {
		s := tick.Open(t.Context(), 1)
		s.Go("a", check.After(2*time.Second))
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		check.Nil(t, s.Close(ctx))
	})
	check.Bubble(t, "with a context that has ended, it cancels at once", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		s := tick.Open(t.Context(), 1)
		s.Go("a", check.UntilCanceled)
		synctest.Wait()
		check.Is(t, s.Close(ctx), tick.ErrClosed)
		empty := tick.Open(t.Context(), 1)
		check.Nil(t, empty.Close(ctx))
	})
	check.Bubble(t, "each call returns the same, and any deadline counts", func(t *testing.T) {
		s := tick.Open(t.Context(), 1)
		s.Go("a", check.UntilCanceled)
		first := make(chan error)
		go func() { first <- s.Close(context.Background()) }()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err := s.Close(ctx)
		check.Is(t, err, context.DeadlineExceeded)
		if got := <-first; got != err {
			t.Fatalf("got %v and %v", got, err)
		}
		if got := s.Close(t.Context()); got != err {
			t.Fatalf("got %v and %v", got, err)
		}
	})
	check.Bubble(t, "runs the cleanups after the tasks", func(t *testing.T) {
		s := tick.Open(t.Context(), 1)
		var order []string
		s.Group().Cleanup("first", func(context.Context) error { order = append(order, "first"); return errLate })
		s.Group().Cleanup("last", func(ctx context.Context) error { order = append(order, "last"); return ctx.Err() })
		s.Go("a", func(context.Context) (int, error) {
			time.Sleep(time.Second)
			order = append(order, "task")
			return 0, nil
		})
		check.Is(t, s.Close(t.Context()), errLate)
		if got := strings.Join(order, " "); got != "task last first" {
			t.Fatalf("got %s", got)
		}
	})
	check.Bubble(t, "a cleanup that calls Goexit does not block the others", func(t *testing.T) {
		s := tick.Open(t.Context(), 1)
		s.Group().Cleanup("exit", func(context.Context) error { runtime.Goexit(); return nil })
		go func() { _ = s.Close(context.Background()) }()
		synctest.Wait()
		check.Is(t, s.Close(t.Context()), tick.ErrGoexit)
	})
}

func TestScopeReports(t *testing.T) {
	check.Bubble(t, "a panic at once, and Close returns it too", func(t *testing.T) {
		var reports check.Reports
		s := tick.Open(tick.WithHook(t.Context(), reports.Hook()), 2)
		s.Go("bad", check.Panicking("oops"))
		synctest.Wait()
		if reports.Count() != 1 {
			t.Fatalf("got %d reports before Close", reports.Count())
		}
		check.PanicError(t, s.Close(t.Context()), "bad", "oops")
		if reports.Count() != 1 {
			t.Fatalf("got %d reports", reports.Count())
		}
	})
	check.Bubble(t, "a loop that gives up", func(t *testing.T) {
		var reports check.Reports
		s := tick.Open(tick.WithHook(t.Context(), reports.Hook()), 1)
		tick.Loop(s.Group(), "bad", tick.RestartPolicy{MaxPanics: 1}, func(context.Context) error { panic("oops") })
		synctest.Wait()
		if reports.Count() != 2 {
			t.Fatalf("got %d reports before Close", reports.Count())
		}
		check.PanicError(t, s.Close(t.Context()), "bad", "oops")
	})
	check.Bubble(t, "a task that ignores the cancel of Close", func(t *testing.T) {
		stuck := check.NewStuck()
		s := tick.Open(tick.WithHook(t.Context(), stuck.Hook()), 1)
		s.Go("deaf", check.After(time.Minute))
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		check.Nil(t, s.Close(ctx))
		stuck.Got(t, "deaf at 11s")
	})
	t.Run("a task that came too late, if nobody reads its error", func(t *testing.T) {
		lost := make(chan error, 1)
		hook := &tick.Hook{Lost: func(_ context.Context, _ tick.TaskInfo, err error) { lost <- err }}
		s := tick.Open(tick.WithHook(t.Context(), hook), 1)
		check.Nil(t, s.Close(t.Context()))
		s.Go("late", check.Value(1))
		for {
			runtime.GC()
			select {
			case err := <-lost:
				check.Is(t, err, tick.ErrClosed)
				return
			case <-time.After(10 * time.Millisecond):
			}
		}
	})
}

// TestScopeUnderLoad starts tasks from many goroutines while others close the scope. Each
// task must run or be refused, and nothing may run after a Close.
func TestScopeUnderLoad(t *testing.T) {
	for range 300 {
		s := tick.Open(context.Background(), tick.Limit(1+rand.IntN(3)))
		var ran, answered, refused, running atomic.Int64
		var wg sync.WaitGroup
		f := func(context.Context) (int, error) {
			running.Add(1)
			defer running.Add(-1)
			runtime.Gosched()
			ran.Add(1)
			return 0, nil
		}
		for range 4 {
			wg.Go(func() {
				for range 10 {
					_, err := s.Go("t", f).Wait()
					switch {
					case err == nil:
						answered.Add(1)
					case errors.Is(err, tick.ErrNotStarted):
						refused.Add(1)
					default:
						t.Errorf("got %v", err)
					}
				}
			})
		}
		for range 2 {
			wg.Go(func() {
				time.Sleep(time.Duration(rand.IntN(50)) * time.Microsecond)
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(rand.IntN(50))*time.Microsecond)
				defer cancel()
				if rand.IntN(3) == 0 {
					s.Cancel()
				}
				_ = s.Close(ctx)
				if n := running.Load(); n != 0 {
					t.Errorf("Close returned while %d tasks ran", n)
				}
			})
		}
		wg.Wait()
		if ran.Load() != answered.Load() || answered.Load()+refused.Load() != 40 {
			t.Fatalf("%d ran, %d were answered, %d were refused", ran.Load(), answered.Load(), refused.Load())
		}
	}
}

func allStacks() string {
	buf := make([]byte, 1<<20)
	return string(buf[:runtime.Stack(buf, true)])
}
