package item_test

import (
	"context"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

// TestStuck has three items of five that ignore the cancel. With a limit of 4, the last item
// never starts.
func TestStuck(t *testing.T) {
	items := []int{0, 1, 2, 3, 4}
	f := func(ctx context.Context, i int) (int, error) {
		if i < 3 {
			time.Sleep(time.Minute)
		}
		<-ctx.Done()
		return 0, ctx.Err()
	}
	each := func(ctx context.Context, i int) error { _, err := f(ctx, i); return err }
	for name, run := range map[string]func(context.Context) error{
		"Map":          func(ctx context.Context) error { _, err := tick.Map(ctx, 4, "m", items, f); return err },
		"MapAll":       func(ctx context.Context) error { _, err := tick.MapAll(ctx, 4, "m", items, f); return err },
		"ForEach":      func(ctx context.Context) error { return tick.ForEach(ctx, 4, "m", items, each) },
		"ForEachIndex": func(ctx context.Context) error { return tick.ForEachIndex(ctx, 4, "m", 5, each) },
	} {
		check.Bubble(t, name, func(t *testing.T) {
			stuck := check.NewStuck()
			ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), stuck.Hook()))
			time.AfterFunc(time.Second, cancel)
			check.Is(t, run(ctx), context.Canceled)
			stuck.Got(t, "m at 11s", "m at 11s", "m at 11s")
		})
	}

	check.Bubble(t, "after the failure of another item", func(t *testing.T) {
		stuck := check.NewStuck()
		_, err := tick.Map(tick.WithHook(t.Context(), stuck.Hook()), 2, "m", items, func(_ context.Context, i int) (int, error) {
			time.Sleep(time.Duration(i) * time.Minute)
			if i == 1 {
				return 0, check.ErrBoom
			}
			return 0, nil
		})
		check.Is(t, err, check.ErrBoom)
		stuck.Got(t, "m at 1m10s")
	})
}
