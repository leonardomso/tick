package group

import (
	"context"
	"sync/atomic"

	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

// Map is tick.Map.
func Map[T, R any]( //nolint:gocognit // the blocks for trace count too
	ctx context.Context, limit int, name string, items []T, f func(context.Context, T) (R, error),
) ([]R, error) {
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
				// These two steps run for each item. So they are not in a function,
				// which makes a short item slower, even if Go inlines it.
				if trace.On {
					i = traceTake(&next, first)
				} else {
					i = int(next.Add(1)) - 1
				}
				if i >= len(items) {
					return
				}
				if trace.On {
					trace.Step(&next, "Look", nil, i+1)
				}
				if ctx.Err() != nil {
					*err = core.NotStarted(core.Label(name, i), core.Canceled(ctx))
					return
				}
				if first && i+1 < len(items) && addWorker(&next, &workers, i) < highest {
					// If items remain at a cancel, this worker sees it too.
					g.SpawnExtra(name, work)
				}
				if trace.On {
					trace.Step(&next, "Call", nil, i+1)
				}
				core.Exec(ctx, g.hook, name, i, call, &results[i], err)
				if trace.On {
					trace.Step(&next, "End", nil, i+1)
				}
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

// addWorker counts the workers that the worker of item i, and others, wanted to
// start.
func addWorker(next, workers *atomic.Int64, i int) int64 {
	if trace.On {
		done := trace.Order()
		defer done()
	}
	n := workers.Add(1)
	if trace.On {
		trace.Step(next, "Count", trace.State{"count": n}, i+1)
	}
	return n
}
