package tick

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
)

// Race starts the tasks in order, at most limit at a time, and returns the
// first success. That success cancels the other tasks, and Race returns only
// after they have all ended. A task that is still waiting for a free place then
// never starts.
//
// If every task fails, Race returns all the errors joined with [errors.Join],
// in the order of tasks. If ctx ends first, the result matches ctx.Err() and
// [context.Cause]. It matches [ErrNotStarted] only if none of the tasks ran.
//
// A panic before a success cancels the other tasks at once and is the error
// that Race returns. A panic after that, which a task that was still running
// may cause, goes to [Hook.Panicked], because nobody is certain to read it.
// The tasks are named name[0], name[1] and so on in panics; the [Hook] sees
// name.
//
// Race panics if limit is below 1 or if there are no tasks.
func Race[T any](ctx context.Context, limit Limit, name string, tasks ...func(context.Context) (T, error)) (T, error) {
	limit.check()
	if len(tasks) == 0 {
		panic(fmt.Sprintf("tick: Race(%q) needs at least one task", name))
	}
	c := &contest[T]{}
	c.open(ctx, name)
	defer c.cancel()
	var wg sync.WaitGroup
	slots := make(chan struct{}, min(int(limit), len(tasks)))
	for i, task := range tasks {
		select {
		case slots <- struct{}{}:
		case <-c.ctx.Done():
		}
		if !c.begin() {
			for ; i < len(tasks); i++ {
				c.skip(i)
			}
			break
		}
		wg.Go(func() {
			defer func() { <-slots }()
			c.run(i, task)
		})
	}
	wg.Wait()
	return c.result()
}

// contest runs copies of a task until one succeeds. [Race] and [Hedge] decide
// when a copy starts, and wait for all of them before they read the result.
type contest[T any] struct {
	parent context.Context
	ctx    context.Context // ends when the contest is decided, or the parent ends
	cancel context.CancelFunc
	hook   *Hook
	name   string

	mu      sync.Mutex
	closed  bool // decided: later results are dropped, and nothing starts
	running int
	won     bool
	val     T
	fatal   error   // the panic that decided
	errs    []error // failures, by copy
}

func (c *contest[T]) open(parent context.Context, name string) {
	c.parent, c.hook, c.name = parent, hookFrom(parent), name
	c.ctx, c.cancel = context.WithCancel(parent)
}

// begin counts a copy as running. It reports false if the contest has ended;
// the copy must then not run.
func (c *contest[T]) begin() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.ctx.Err() != nil {
		return false
	}
	c.running++
	return true
}

// run runs copy i, for which begin has returned true.
func (c *contest[T]) run(i int, f func(context.Context) (T, error)) {
	var val T
	var err error
	// Deferred, because exec does not return when f calls runtime.Goexit.
	defer func() { c.finish(i, val, err) }()
	exec(c.ctx, c.hook, c.name, i, f, &val, &err)
}

// finish records the result of copy i. The first success or panic decides the
// contest and cancels the other copies.
func (c *contest[T]) finish(i int, val T, err error) {
	late := false
	c.mu.Lock()
	c.running--
	loud := panicked(c.parent, err)
	switch {
	case loud && c.closed:
		late = true // nobody reads this one
	case loud:
		c.fatal = err
		c.close()
	case c.closed:
	case err == nil:
		c.won, c.val = true, val
		c.close()
	default:
		c.setErr(i, err)
	}
	c.mu.Unlock()
	if late {
		c.hook.reportAll(c.parent, err)
	}
}

// close decides the contest. c.mu is held.
func (c *contest[T]) close() {
	c.closed = true
	c.cancel()
}

func (c *contest[T]) setErr(i int, err error) {
	for len(c.errs) <= i {
		c.errs = append(c.errs, nil)
	}
	c.errs[i] = err
}

// skip records that copy i never ran because the parent ended.
func (c *contest[T]) skip(i int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.setErr(i, notStarted(label(c.name, i), canceled(c.parent)))
	}
}

// result must be called after every copy has ended.
func (c *contest[T]) result() (T, error) {
	var zero T
	if c.won {
		return c.val, nil
	}
	if c.fatal != nil {
		return zero, markRan(true, c.fatal)
	}
	errs := slices.DeleteFunc(c.errs, func(err error) bool { return err == nil })
	ran := slices.ContainsFunc(errs, func(err error) bool { return !errors.Is(err, ErrNotStarted) })
	if err := c.parent.Err(); err != nil {
		all := errors.Join(errs...)
		if !errors.Is(all, err) || !errors.Is(all, context.Cause(c.parent)) {
			errs = slices.Insert(errs, 0, canceled(c.parent))
		}
	}
	if len(errs) == 1 {
		return zero, errs[0]
	}
	return zero, markRan(ran, errors.Join(errs...))
}
