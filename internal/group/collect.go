package group

import (
	"context"
	"sync"

	"github.com/leonardomso/tick/internal/core"
)

// Collect is tick.Collect.
func Collect[T any](ctx context.Context, limit int, f func(context.Context, *Collector[T]) error) ([]T, error) {
	c, err := collect(ctx, limit, firstFailure, "Collect", f)
	if err != nil {
		return nil, err
	}
	return gather(c, func(r core.Result[T]) T { return r.Value }), nil
}

// CollectAll is tick.CollectAll.
func CollectAll[T any](ctx context.Context, limit int, f func(context.Context, *Collector[T]) error) ([]core.Result[T], error) {
	c, err := collect(ctx, limit, allFailures, "CollectAll", f)
	return gather(c, func(r core.Result[T]) core.Result[T] { return r }), err
}

func collect[T any](ctx context.Context, limit int, mode mode, name string, f func(context.Context, *Collector[T]) error) (*Collector[T], error) {
	c := &Collector[T]{}
	_, err := run(ctx, limit, mode, name, func(ctx context.Context, g *Group) (struct{}, error) {
		c.group = g
		return struct{}{}, f(ctx, c)
	})
	return c, err
}

// Collector is tick.Collector. It keeps its tasks in a list, in the order of the
// calls of Go. So a task is the only memory that a call needs, and the results get
// a slice of the right size at the end.
type Collector[T any] struct {
	group *Group

	mu          sync.Mutex
	first, last *collectTask[T]
	count       int
}

// Go is the method Go of tick.Collector.
func (c *Collector[T]) Go(name string, f func(context.Context) (T, error)) {
	if f == nil {
		f = missing[T]
	}
	t := &collectTask[T]{name: name, f: f}
	c.mu.Lock()
	if c.first == nil {
		c.first = t
	} else {
		c.last.after = t
	}
	c.last = t
	c.count++
	c.mu.Unlock()
	c.group.add(name, t)
}

// missing is what runs if the caller gave no function. The task then panics, as that of
// every other group.
func missing[T any](ctx context.Context) (T, error) {
	var f func(context.Context) (T, error)
	return f(ctx) //nolint:govet // this panic is the purpose
}

// gather returns a part of the result of each task, after all tasks have ended. It
// skips a task of which the call of Go came too late and panicked.
func gather[T, R any](c *Collector[T], part func(core.Result[T]) R) []R {
	c.mu.Lock()
	defer c.mu.Unlock()
	all := make([]R, 0, c.count)
	for t := c.first; t != nil; t = t.after {
		if t.f == nil {
			all = append(all, part(t.Result))
		}
	}
	return all
}

// collectTask is a task and its result, in one allocation.
type collectTask[T any] struct {
	link
	core.Result[T]

	after *collectTask[T] // the task of the next call of Go
	name  string
	f     func(context.Context) (T, error) // nil if the task has ended
}

func (t *collectTask[T]) label() string { return t.name }

func (t *collectTask[T]) run(g *Group) {
	if g.ended("Start", t) {
		t.refuse(g)
		return
	}
	defer t.settle(g)
	core.Exec(g.outcome.ctx, g.hook, t.name, core.Single, t.f, &t.Value, &t.Err)
}

func (t *collectTask[T]) settle(g *Group) {
	t.f = nil // also to not keep what f captured until the end
	g.settle(t, t.Err)
}

func (t *collectTask[T]) refuse(g *Group) {
	t.Err = core.NotStarted(t.name, core.Canceled(g.outcome.ctx))
	t.settle(g)
}
