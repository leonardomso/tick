package loop_test

import (
	"context"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

func TestStuck(t *testing.T) {
	check.Bubble(t, "a turn that ignores the cancel, and not a loop that waits", func(t *testing.T) {
		stuck := check.NewStuck()
		ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), stuck.Hook()))
		time.AfterFunc(time.Second, cancel)
		slow := func(context.Context) error { time.Sleep(time.Minute); return nil }
		_, err := tick.Run(ctx, 4, func(_ context.Context, g *tick.Group) (check.None, error) {
			tick.Loop(g, "loop", tick.RestartPolicy{}, slow)
			tick.Every(g, "every", time.Hour, tick.RestartPolicy{}, slow)
			tick.Every(g, "waits", time.Hour, tick.RestartPolicy{}, func(context.Context) error { return nil })
			tick.Loop(g, "backoff", tick.RestartPolicy{MaxPanics: 1, Backoff: tick.Backoff{Min: time.Hour}},
				func(context.Context) error { panic("p") })
			return check.None{}, nil
		})
		check.Nil(t, err)
		stuck.Got(t, "loop at 11s", "every at 11s")
	})
}
