package guard_test

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/guard"
	"github.com/leonardomso/tick/internal/check"
)

// copies returns a function of which copy i runs as fs[i] does.
func copies(fs ...func(context.Context) (int, error)) func(context.Context) (int, error) {
	var n atomic.Int32
	return func(ctx context.Context) (int, error) { return fs[n.Add(1)-1](ctx) }
}

func TestHedgeStuck(t *testing.T) {
	type run = func(context.Context) (int, error)
	hour, minute := check.After(time.Hour), check.After(time.Minute)
	fails := func(context.Context) (int, error) { time.Sleep(2 * time.Second); return 0, check.ErrBoom }
	panics := func(context.Context) (int, error) { time.Sleep(2 * time.Second); panic("late") }

	for name, c := range map[string]struct {
		attempts int
		copies   []run
		cancel   time.Duration // of the parent
		want     []string
	}{
		// A copy starts each second.
		"copy 0, which is on the goroutine of the caller": {2, []run{hour, check.Value(1)}, 0, []string{"Hedge at 11s"}},
		"copy 1":       {2, []run{check.After(2 * time.Second), hour}, 0, []string{"Hedge at 12s"}},
		"two of three": {3, []run{hour, minute, check.Value(1)}, 0, []string{"Hedge at 12s", "Hedge at 12s"}},
		"two of three, and one copy never starts": {4, []run{hour, minute, check.Value(1)}, 0, []string{"Hedge at 12s", "Hedge at 12s"}},
		"a panic":                                {2, []run{hour, check.Panicking("p")}, 0, []string{"Hedge at 11s"}},
		"the parent ends before copy 1":          {2, []run{hour}, time.Second / 2, []string{"Hedge at 11s"}},
		"the parent ends, and copy 1 with it":    {2, []run{hour, check.UntilCanceled}, 5 * time.Second, []string{"Hedge at 15s"}},
		"the parent ends, and copy 0 with it":    {2, []run{check.UntilCanceled, hour}, 5 * time.Second, []string{"Hedge at 15s"}},
		"the parent ends, and no copy with it":   {2, []run{minute, hour}, 5 * time.Second, []string{"Hedge at 1m10s"}},
		"copy 0 fails, and then the parent ends": {2, []run{fails, hour}, 5 * time.Second, []string{"Hedge at 15s"}},
		"a panic after the first success":        {3, []run{hour, panics, check.Value(1)}, 0, []string{"Hedge at 12s"}},
		"all end in time":                        {2, []run{check.After(10 * time.Second), check.Value(1)}, 0, nil},
		"no cancel":                              {2, []run{minute}, 0, nil},
	} {
		check.Bubble(t, name, func(t *testing.T) {
			stuck := check.NewStuck()
			ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), stuck.Hook()))
			defer cancel()
			if c.cancel > 0 {
				time.AfterFunc(c.cancel, cancel)
			}
			delay := time.Second
			if name == "no cancel" {
				delay = time.Hour
			}
			_, _ = guard.Hedge(delay, c.attempts, copies(c.copies...))(ctx)
			stuck.Got(t, c.want...)
		})
	}

	check.Bubble(t, "copy 0 calls Goexit", func(t *testing.T) {
		stuck := check.NewStuck()
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = guard.Hedge(time.Second, 2, copies(func(context.Context) (int, error) {
				time.Sleep(2 * time.Second)
				runtime.Goexit()
				return 0, nil
			}, hour))(tick.WithHook(t.Context(), stuck.Hook()))
		}()
		<-done
		stuck.Got(t, "Hedge at 12s")
	})

	check.Bubble(t, "reports turned off", func(t *testing.T) {
		stuck := check.NewStuck()
		hook := stuck.Hook()
		hook.StuckAfter = -1
		_, err := guard.Hedge(time.Second, 2, copies(minute, check.Value(1)))(tick.WithHook(t.Context(), hook))
		check.Nil(t, err)
		stuck.Got(t)
	})

	for name, bad := range map[string]func(){
		"panics":       func() { panic("stuck") },
		"calls Goexit": runtime.Goexit,
		"blocks":       func() { time.Sleep(time.Hour) },
	} {
		check.Bubble(t, "Stuck "+name, func(t *testing.T) {
			logs := check.CaptureLogs(t)
			var calls, ended atomic.Int32
			hook := &tick.Hook{Stuck: func(context.Context, tick.TaskInfo) { calls.Add(1); defer ended.Add(1); bad() }}
			v, err := guard.Hedge(time.Second, 3, copies(minute, minute, check.Value(7)))(tick.WithHook(t.Context(), hook))
			if v != 7 || err != nil {
				t.Fatalf("got %d, %v", v, err)
			}
			if calls.Load() != 2 || ended.Load() != 2 {
				t.Fatalf("Stuck had %d calls, and %d have ended", calls.Load(), ended.Load())
			}
			if name == "panics" && logs.Count() != 4 {
				t.Fatalf("got %d messages", logs.Count())
			}
		})
	}
}

func TestTimeoutStuck(t *testing.T) {
	check.Bubble(t, "only the group around it has a report", func(t *testing.T) {
		stuck := check.NewStuck()
		ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), stuck.Hook()))
		time.AfterFunc(20*time.Second, cancel)
		_, err := tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("load", guard.Timeout(time.Second, check.After(time.Minute)))
			return check.None{}, nil
		})
		check.Nil(t, err)
		stuck.Got(t, "load at 30s")
	})
}
