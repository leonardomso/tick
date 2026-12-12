package group

import (
	"context"
	"sync"

	"github.com/leonardomso/tick/internal/core"
)

// Collect is tick.Collect.
func Collect[T any](ctx context.Context, limit int, f func(context.Context, *Collector[T]) error) ([]T, error) {
	c := &Collector[T]{}
	_, err := run(ctx, limit, false, "Collect", func(g *Group) (struct{}, error) {
		c.group = g
		return struct{}{}, f(g.Context(), c)
	})
	if err != nil {
		return nil, err
	}
	return c.results(), nil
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

// results returns the results after all tasks have succeeded.
func (c *Collector[T]) results() []T {
	c.mu.Lock()
	defer c.mu.Unlock()
	all := make([]T, 0, c.count)
	for t := c.first; t != nil; t = t.after {
		all = append(all, t.val)
	}
	return all
}

// collectTask is a task and its result, in one allocation.
type collectTask[T any] struct {
	link

	after *collectTask[T] // the task of the next call of Go
	name  string
	f     func(context.Context) (T, error)
	val   T
	err   error
}

func (t *collectTask[T]) run(g *Group) {
	if g.ended("Start", t) {
		t.refuse(g)
		return
	}
	defer t.settle(g)
	core.Exec(g.outcome.ctx, g.hook, t.name, core.Single, t.f, &t.val, &t.err)
}

func (t *collectTask[T]) settle(g *Group) {
	t.f = nil // do not keep what f captured until the end
	g.settle(t, t.err)
}

func (t *collectTask[T]) refuse(g *Group) {
	t.err = core.NotStarted(t.name, core.Canceled(g.outcome.ctx))
	t.settle(g)
}
