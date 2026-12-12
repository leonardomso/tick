package item

import (
	"context"
	"errors"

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

// ForEach is tick.ForEach.
func ForEach[T any](ctx context.Context, limit int, name string, items []T, f func(context.Context, T) error) error {
	_, err := Map(ctx, limit, name, items, func(ctx context.Context, item T) (struct{}, error) { return struct{}{}, f(ctx, item) })
	return err
}

// Result is tick.Result.
type Result[R any] struct {
	Value R
	Err   error
}

// MapAll is tick.MapAll.
func MapAll[T, R any](ctx context.Context, limit int, name string, items []T, f func(context.Context, T) (R, error)) ([]Result[R], error) {
	core.CheckLimit(limit)
	results := make([]Result[R], len(items))
	if len(items) == 0 {
		return results, nil
	}
	if ctx.Err() != nil {
		for i := range results {
			results[i].Err = core.NotStarted(core.Label(name, i), core.Canceled(ctx))
		}
		return results, core.NotStarted(name, core.Canceled(ctx))
	}
	w := &work[T, Result[R]]{name: name, items: items, results: results}
	w.f = func(ctx context.Context, item T) (Result[R], error) {
		val, err := f(ctx, item)
		return Result[R]{Value: val}, err
	}
	w.keep = func(i int, err error) {
		results[i].Err = err
		w.group.Fail(err)
	}
	err := w.do(ctx, limit)
	first := int(w.next.Load()) // that no worker took
	for i := first; i < len(items); i++ {
		results[i].Err = w.refuse(i)
	}
	if first < len(items) && !core.Echoes(w.group.Context(), err) {
		// The group did not see that the cancel cut items: the last worker ended with
		// runtime.Goexit, and no other one has started.
		err = errors.Join(core.Canceled(w.group.Context()), err)
	}
	return results, err
}
