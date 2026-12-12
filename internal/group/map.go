package group

import (
	"context"
	"sync/atomic"

	"github.com/leonardomso/tick/internal/core"
)

// Map is tick.Map.
func Map[T, R any](ctx context.Context, limit int, name string, items []T, f func(context.Context, T) (R, error)) ([]R, error) {
	core.CheckLimit(limit)
	if len(items) == 0 {
		return []R{}, nil
	}
	if ctx.Err() != nil {
		return nil, core.NotStarted(name, core.Canceled(ctx))
	}
	results := make([]R, len(items))
	_, err := Run(ctx, limit, func(g *Group) (struct{}, error) {
		// One task for each worker and not for each item, so that an item costs
		// no allocation and no switch between goroutines. A worker starts the
		// next one only while items remain, so that a short job does not wake
		// workers that would find nothing to do.
		var next, workers atomic.Int64
		highest := int64(min(limit, len(items)))
		var work func(context.Context, *error)
		work = func(ctx context.Context, err *error) {
			var i int
			call := func(ctx context.Context) (R, error) { return f(ctx, items[i]) }
			for first := true; *err == nil; first = false {
				if i = int(next.Add(1)) - 1; i >= len(items) {
					return
				}
				if ctx.Err() != nil {
					*err = core.NotStarted(core.Label(name, i), core.Canceled(ctx))
					return
				}
				if first && i+1 < len(items) && workers.Add(1) < highest {
					g.Spawn(name, work)
				}
				core.Exec(ctx, g.hook, name, i, call, &results[i], err)
			}
		}
		g.Spawn(name, work)
		return struct{}{}, nil
	})
	if err != nil {
		return nil, err
	}
	return results, nil
}
