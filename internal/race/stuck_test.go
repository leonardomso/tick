package race_test

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

func TestStuck(t *testing.T) {
	hour, minute := check.After(time.Hour), check.After(time.Minute)
	second := check.After(time.Second)

	check.Bubble(t, "the tasks that lost", func(t *testing.T) {
		stuck := check.NewStuck()
		start := time.Now()
		v, err := tick.Race(tick.WithHook(t.Context(), stuck.Hook()), 8, "r", hour, second, check.UntilCanceled, minute)
		if v != 1 || err != nil {
			t.Fatalf("got %d, %v", v, err)
		}
		check.Elapsed(t, start, time.Hour)
		stuck.Got(t, "r at 11s", "r at 11s")
	})

	check.Bubble(t, "after a panic, and after the end of the parent", func(t *testing.T) {
		stuck := check.NewStuck()
		_, err := tick.Race(tick.WithHook(t.Context(), stuck.Hook()), 8, "r", hour, check.Panicking("p"))
		check.PanicError(t, err, "r[1]", "p")
		stuck.Got(t, "r at 10s")

		stuck = check.NewStuck()
		ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), stuck.Hook()))
		time.AfterFunc(time.Second, cancel)
		_, err = tick.Race(ctx, 2, "r", minute, hour, hour) // the third one waits for a slot
		check.Nil(t, err)
		stuck.Got(t, "r at 11s", "r at 11s")
	})

	check.Bubble(t, "not without a cancel, and not for a task that ends", func(t *testing.T) {
		stuck := check.NewStuck()
		ctx := tick.WithHook(t.Context(), stuck.Hook())
		_, err := tick.Race(ctx, 8, "r", minute, hour, func(context.Context) (int, error) { time.Sleep(time.Second); return 0, check.ErrBoom })
		check.Nil(t, err) // the first success comes after a minute, and the last task 59 later
		stuck.Got(t, "r at 1m10s")

		stuck = check.NewStuck()
		_, err = tick.Race(tick.WithHook(t.Context(), stuck.Hook()), 8, "r", minute, check.UntilCanceled, check.After(time.Minute+9*time.Second))
		check.Nil(t, err)
		time.Sleep(time.Hour)
		stuck.Got(t)
	})

	check.Bubble(t, "Stuck blocks, and Race waits for it", func(t *testing.T) {
		ended := false
		hook := &tick.Hook{Stuck: func(context.Context, tick.TaskInfo) { time.Sleep(time.Hour); ended = true }}
		_, err := tick.Race(tick.WithHook(t.Context(), hook), 8, "r", second, minute)
		check.Nil(t, err)
		if !ended {
			t.Fatal("Race returned while Stuck still ran")
		}
	})

	check.Bubble(t, "Stuck calls Goexit for each", func(t *testing.T) {
		calls := 0
		hook := &tick.Hook{Stuck: func(context.Context, tick.TaskInfo) { calls++; runtime.Goexit() }}
		_, err := tick.Race(tick.WithHook(t.Context(), hook), 8, "r", hour, second, minute)
		check.Nil(t, err)
		if calls != 2 {
			t.Fatalf("got %d calls", calls)
		}
	})
}
