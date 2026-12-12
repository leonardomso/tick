package item

import (
	"context"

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
	w := &work[T, R]{name: name, f: f, items: items, results: make([]R, len(items))}
	if err := w.do(ctx, limit); err != nil {
		return nil, err
	}
	return w.results, nil
}
