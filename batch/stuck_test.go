package batch_test

import (
	"context"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/batch"
	"github.com/leonardomso/tick/internal/check"
)

func TestStuck(t *testing.T) {
	// Each item is how long its batch takes. Below 0, the batch ends with its context.
	f := func(ctx context.Context, items []time.Duration) ([]time.Duration, error) {
		if items[0] < 0 {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		time.Sleep(items[0])
		return items, nil
	}
	// do starts a batch for each item, each with its own hook.
	do := func(t *testing.T, b *batch.Batcher[time.Duration, time.Duration], hook *tick.Hook, items ...time.Duration) {
		t.Helper()
		for _, item := range items {
			go func() { _, _ = b.Do(tick.WithHook(context.Background(), hook), item) }()
			synctest.Wait()
		}
	}
	// after returns a context that ends after d.
	after := func(d time.Duration) context.Context {
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(d, cancel)
		return ctx
	}

	check.Bubble(t, "each batch goes to its own hook, once", func(t *testing.T) {
		logs := check.CaptureLogs(t)
		stuck, other := check.NewStuck(), check.NewStuck()
		late := other.Hook()
		late.StuckAfter = 20 * time.Second
		b := batch.New("save", f, batch.Policy{MaxSize: 1, Limit: 8})
		do(t, b, stuck.Hook(), time.Millisecond, time.Hour, -1, 5*time.Second, time.Minute)
		do(t, b, late, time.Hour, 15*time.Second)
		do(t, b, nil, time.Hour)
		time.AfterFunc(5*time.Second, func() { _ = b.Shutdown(after(0)) }) // a second one adds no report
		check.Is(t, b.Shutdown(after(time.Second)), context.Canceled)
		stuck.Got(t, "save at 11s", "save at 11s")
		other.Got(t, "save at 21s")
		if logs.Count() != 1 {
			t.Fatalf("got %d messages, want one for the batch without a hook", logs.Count())
		}
	})

	check.Bubble(t, "not for a Shutdown that only waits", func(t *testing.T) {
		stuck := check.NewStuck()
		b := batch.New("save", f, batch.Policy{MaxSize: 1, Limit: 1})
		do(t, b, stuck.Hook(), time.Minute, time.Minute)
		check.Shutdown(t, b)
		stuck.Got(t)
	})

	check.Bubble(t, "after a batch that called Goexit", func(t *testing.T) {
		stuck := check.NewStuck()
		b := batch.New("save", func(ctx context.Context, items []time.Duration) ([]time.Duration, error) {
			if items[0] == 0 {
				runtime.Goexit()
			}
			return f(ctx, items)
		}, batch.Policy{MaxSize: 1, Limit: 2})
		do(t, b, stuck.Hook(), 0, time.Hour, 0, time.Minute)
		check.Nil(t, b.Shutdown(after(time.Second)))
		stuck.Got(t, "save at 11s", "save at 11s")
	})
	check.Bubble(t, "Stuck blocks, and Shutdown waits for it", func(t *testing.T) {
		ended := false
		hook := &tick.Hook{Stuck: func(context.Context, tick.TaskInfo) { time.Sleep(time.Hour); ended = true }}
		b := batch.New("save", f, batch.Policy{MaxSize: 1, Limit: 1})
		do(t, b, hook, time.Minute)
		check.Nil(t, b.Shutdown(after(time.Second)))
		if !ended {
			t.Fatal("Shutdown returned while Stuck still ran")
		}
	})

	check.Bubble(t, "batches that ended in any order are forgotten", func(t *testing.T) {
		stuck := check.NewStuck()
		b := batch.New("save", f, batch.Policy{MaxSize: 1, Limit: 4})
		do(t, b, stuck.Hook(), 1*time.Second, 2*time.Second, time.Hour, 3*time.Second)
		time.Sleep(4 * time.Second)
		do(t, b, stuck.Hook(), time.Hour, time.Second, 2*time.Second)
		time.Sleep(4 * time.Second)
		check.Nil(t, b.Shutdown(after(time.Second)))
		stuck.Got(t, "save at 19s", "save at 19s")
	})
}
