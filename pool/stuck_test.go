package pool_test

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/pool"
)

func TestStuck(t *testing.T) {
	// f returns a task that runs for d. Below 0, the task ends with its context.
	f := func(d time.Duration) func(context.Context) (int, error) {
		return func(ctx context.Context) (int, error) {
			if d < 0 {
				<-ctx.Done()
				return 0, ctx.Err()
			}
			time.Sleep(d)
			return 0, nil
		}
	}
	with := func(hook *tick.Hook) context.Context { return tick.WithHook(context.Background(), hook) }
	after := func(d time.Duration) context.Context {
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(d, cancel)
		return ctx
	}

	check.Bubble(t, "each task goes to its own hook, once", func(t *testing.T) {
		logs := check.CaptureLogs(t)
		stuck, other := check.NewStuck(), check.NewStuck()
		late := other.Hook()
		late.StuckAfter = 20 * time.Second
		p := pool.New("save", pool.Policy{Workers: 8, Queue: 8})
		p.Go(with(stuck.Hook()), f(time.Hour))
		p.Go(with(stuck.Hook()), f(-1))
		p.Go(with(stuck.Hook()), f(5*time.Second))
		p.GoKey(with(stuck.Hook()), "key", f(time.Minute))
		p.GoKey(with(stuck.Hook()), "key", f(time.Minute)) // never starts
		p.Go(with(late), f(time.Hour))
		p.Go(with(late), f(15*time.Second))
		p.Go(context.Background(), f(time.Hour))
		synctest.Wait()
		time.AfterFunc(5*time.Second, func() { _ = p.Shutdown(after(0)) }) // a second one adds no report
		if err := p.Shutdown(after(time.Second)); err == nil {
			t.Fatal("Shutdown returned nil after it dropped a task")
		}
		stuck.Got(t, "save at 11s", "save at 11s")
		other.Got(t, "save at 21s")
		if logs.Count() != 1 {
			t.Fatalf("got %d messages, want one for the task without a hook", logs.Count())
		}
	})

	check.Bubble(t, "not for a Shutdown that only waits", func(t *testing.T) {
		stuck := check.NewStuck()
		p := pool.New("save", pool.Policy{Workers: 1, Queue: 1})
		p.Go(with(stuck.Hook()), f(time.Minute))
		p.Go(with(stuck.Hook()), f(time.Minute))
		check.Shutdown(t, p)
		stuck.Got(t)
	})

	check.Bubble(t, "the context has the values of the caller and the cause", func(t *testing.T) {
		type key struct{}
		for _, cancelable := range []bool{false, true} {
			var value any
			var cause error
			ctx := context.WithValue(with(&tick.Hook{Stuck: func(ctx context.Context, _ tick.TaskInfo) {
				value, cause = ctx.Value(key{}), context.Cause(ctx)
			}}), key{}, 7)
			if cancelable {
				var cancel func()
				ctx, cancel = context.WithTimeout(ctx, 24*time.Hour)
				t.Cleanup(cancel)
			}
			p := pool.New("save", pool.Policy{Workers: 1, Queue: 0})
			p.Go(ctx, f(time.Hour))
			synctest.Wait()
			check.Nil(t, p.Shutdown(after(0)))
			if value != 7 || !errors.Is(cause, pool.ErrClosed) {
				t.Fatalf("cancelable %v: Stuck got the value %v and the cause %v", cancelable, value, cause)
			}
		}
	})

	check.Bubble(t, "after a task that called Goexit", func(t *testing.T) {
		stuck := check.NewStuck()
		p := pool.New("save", pool.Policy{Workers: 1, Queue: 2})
		p.Go(with(stuck.Hook()), func(context.Context) (int, error) { runtime.Goexit(); return 0, nil })
		p.Go(with(stuck.Hook()), f(time.Hour))
		synctest.Wait()
		check.Nil(t, p.Shutdown(after(time.Second)))
		stuck.Got(t, "save at 11s")
	})

	check.Bubble(t, "Stuck blocks, and Shutdown waits for it", func(t *testing.T) {
		ended := false
		hook := &tick.Hook{Stuck: func(context.Context, tick.TaskInfo) { time.Sleep(time.Hour); ended = true }}
		p := pool.New("save", pool.Policy{Workers: 1, Queue: 0})
		p.Go(with(hook), f(time.Minute))
		synctest.Wait()
		check.Nil(t, p.Shutdown(after(time.Second)))
		if !ended {
			t.Fatal("Shutdown returned while Stuck still ran")
		}
	})
}
