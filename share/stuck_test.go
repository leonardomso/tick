package share_test

import (
	"context"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/share"
)

func TestStuck(t *testing.T) {
	// timed returns a context that ends after d.
	timed := func(t *testing.T, hook *tick.Hook, d time.Duration) context.Context {
		t.Helper()
		ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), hook))
		time.AfterFunc(d, cancel)
		return ctx
	}
	slow := func(context.Context, int) (int, error) { time.Sleep(time.Minute); return 1, nil }

	check.Bubble(t, "when the last caller leaves", func(t *testing.T) {
		stuck := check.NewStuck()
		s := share.New("load", slow)
		_, err := tick.Run(t.Context(), 3, func(_ context.Context, g *tick.Group) (check.None, error) {
			for i := range 3 {
				g.Go("caller", func(context.Context) (int, error) {
					_, _ = s.Do(timed(t, stuck.Hook(), time.Duration(i+1)*time.Second), 1)
					return 0, nil
				})
			}
			return check.None{}, nil
		})
		check.Nil(t, err)
		stuck.Got(t, "load at 13s")
	})

	check.Bubble(t, "not while a caller waits, and not for a call that ends", func(t *testing.T) {
		stuck := check.NewStuck()
		_, err := share.New("load", slow).Do(tick.WithHook(t.Context(), stuck.Hook()), 1)
		check.Nil(t, err)
		_, err = share.New("load", func(ctx context.Context, _ int) (int, error) { return check.UntilCanceled(ctx) }).
			Do(timed(t, stuck.Hook(), time.Second), 1)
		check.Is(t, err, context.Canceled)
		time.Sleep(time.Minute)
		stuck.Got(t)
	})
}
