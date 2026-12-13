package item

import (
	"context"
	"errors"
	"fmt"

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
	w := &work[T, R]{name: name, f: f, items: items, size: int64(len(items)), results: make([]R, len(items))}
	if err := w.do(ctx, limit); err != nil {
		return nil, err
	}
	return w.results, nil
}

// ForEach is tick.ForEach.
func ForEach[T any](ctx context.Context, limit int, name string, items []T, f func(context.Context, T) error) error {
	core.CheckLimit(limit)
	w := &work[T, struct{}]{name: name, each: f, items: items, size: int64(len(items))}
	return w.forEach(ctx, limit)
}

// ForEachIndex is tick.ForEachIndex.
func ForEachIndex(ctx context.Context, limit int, name string, n int, f func(context.Context, int) error) error {
	core.CheckLimit(limit)
	if n < 0 {
		panic(fmt.Sprintf("tick: ForEachIndex(%q) needs a number of at least 0, got %d", name, n))
	}
	w := &work[struct{}, struct{}]{name: name, index: f, size: int64(n)}
	return w.forEach(ctx, limit)
}

// forEach runs a function that has no result.
func (w *work[T, R]) forEach(ctx context.Context, limit int) error {
	if w.size == 0 {
		return nil
	}
	if ctx.Err() != nil {
		return core.NotStarted(w.name, core.Canceled(ctx))
	}
	return w.do(ctx, limit)
}

// MapAll is tick.MapAll.
func MapAll[T, R any](ctx context.Context, limit int, name string, items []T, f func(context.Context, T) (R, error)) ([]core.Result[R], error) {
	core.CheckLimit(limit)
	results := make([]core.Result[R], len(items))
	if len(items) == 0 {
		return results, nil
	}
	if ctx.Err() != nil {
		for i := range results {
			results[i].Err = core.NotStarted(core.Label(name, i), core.Canceled(ctx))
		}
		return results, core.NotStarted(name, core.Canceled(ctx))
	}
	w := &work[T, core.Result[R]]{name: name, items: items, size: int64(len(items)), results: results}
	w.f = func(ctx context.Context, item T) (core.Result[R], error) {
		val, err := f(ctx, item)
		return core.Result[R]{Value: val}, err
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
