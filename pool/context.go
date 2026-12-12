package pool

import (
	"context"
	"sync/atomic"
)

// valuesContext is canceled like Context, and has the values of values. A task
// whose own context cannot end gets it.
type valuesContext struct {
	context.Context // Drain.Ctx

	values context.Context
}

// Value asks Drain.Ctx first. It has no values of a user, but context.Cause finds
// the canceled context through a value. A caller can pass a type that hides the
// end of a request, and this value of the request must not win.
func (c *valuesContext) Value(key any) any {
	if v := c.Context.Value(key); v != nil {
		return v
	}
	return c.values.Value(key)
}

// taskContext is the context of a task whose own context can end. It ends with
// that one, and also when the pool cancels the task, and when the task has ended.
//
// context.WithCancelCause gives such a context too. But it takes a lock of the
// parent twice, and many tasks can have the same parent. So taskContext calls it
// only if somebody asks for Done, or if it must end before its parent.
type taskContext struct {
	context.Context // of the caller

	own   atomic.Pointer[ownContext]
	ended atomic.Bool // the task has ended
}

type ownContext struct {
	context.Context

	cancel context.CancelCauseFunc
}

// Done returns a channel that is closed when c ends.
func (c *taskContext) Done() <-chan struct{} { return c.force().Done() }

// Err says why c has ended.
func (c *taskContext) Err() error { return c.now().Err() }

// Value returns a value of the caller. context.Cause uses it too.
func (c *taskContext) Value(key any) any { return c.now().Value(key) }

// now returns a context that has ended if c has. It is the one of the caller while
// nothing else could have ended c.
func (c *taskContext) now() context.Context {
	if own := c.own.Load(); own != nil {
		return own
	}
	if c.ended.Load() {
		return c.force()
	}
	return c.Context
}

// force returns the context that can end before that of the caller.
func (c *taskContext) force() *ownContext {
	if own := c.own.Load(); own != nil {
		return own
	}
	ctx, cancel := context.WithCancelCause(c.Context)
	own := &ownContext{ctx, cancel}
	if !c.own.CompareAndSwap(nil, own) {
		cancel(nil) // another goroutine was first
		return c.own.Load()
	}
	if c.ended.Load() { // after the swap, so that end or this call cancels it
		cancel(nil)
	}
	return own
}

// cancel ends c because of cause.
func (c *taskContext) cancel(cause error) { c.force().cancel(cause) }

// end ends c after its task.
func (c *taskContext) end() {
	c.ended.Store(true)
	if own := c.own.Load(); own != nil {
		own.cancel(nil)
	}
}
