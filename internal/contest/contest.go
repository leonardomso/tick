// Package contest holds what Race and Hedge share: copies of a task of which the
// first success wins.
package contest

import (
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

// Contest runs copies of a task until one succeeds. Race and Hedge decide
// when a copy starts, and wait for all of them before they read the result.
type Contest[T any] struct {
	parent context.Context
	ctx    context.Context // ends when the contest is decided, or the parent ends
	cancel context.CancelFunc
	hook   *core.Hook
	name   string

	mu      sync.Mutex
	closed  bool // decided: later results are dropped, and nothing starts
	running int
	cut     bool // a copy failed after the end of the parent
	won     bool
	val     T
	fatal   error   // the panic that decided
	errs    []error // failures, by copy
}

// Open prepares the contest. The copies get a context that derives from parent,
// and are named name[i] in errors.
func (c *Contest[T]) Open(parent context.Context, name string) {
	c.parent, c.hook, c.name = parent, core.HookFrom(parent), name
	c.ctx, c.cancel = context.WithCancel(parent) //nolint:gosec // Cancel calls it
}

// Cancel ends the context of the copies. It must be called at the end, too, to
// release that context.
func (c *Contest[T]) Cancel() { c.cancel() }

// Over is closed when the copies have no reason left to run.
func (c *Contest[T]) Over() <-chan struct{} { return c.ctx.Done() }

// IsOver reports whether Over is closed. Unlike Over, it never allocates.
func (c *Contest[T]) IsOver() bool { return c.ctx.Err() != nil }

// Begin counts a copy as running. It reports false if the contest has ended;
// the copy must then not run.
func (c *Contest[T]) Begin() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if trace.On {
		done := trace.Order()
		defer done()
	}
	if c.closed || c.ctx.Err() != nil {
		if trace.On {
			trace.Step(c, "Refuse", nil)
		}
		return false
	}
	c.running++
	if trace.On {
		trace.Step(c, "Begin", nil)
	}
	return true
}

// Run runs copy i, for which Begin has returned true.
func (c *Contest[T]) Run(i int, f func(context.Context) (T, error)) {
	var val T
	var err error
	loud := false
	// Deferred, because Exec does not return when f calls runtime.Goexit.
	defer func() { c.finish(i, val, err, loud) }()
	defer func() { c.read(i, &err, &loud) }()
	core.Exec(c.ctx, c.hook, c.name, i, f, &val, &err)
}

// read finds out whether err holds a panic. This calls methods of err, which a
// user wrote. If one of them panics, that is a panic of copy i, and err becomes
// that. So read must come before finish, which holds c.mu.
func (c *Contest[T]) read(i int, err *error, loud *bool) {
	if *err == nil {
		return
	}
	returned := false
	defer func() {
		if !returned {
			v := recover()
			*err, *loud = core.Unreturned(core.Label(c.name, i), v), v != nil
		}
	}()
	*loud = core.Panicked(c.parent, *err)
	_ = errors.Is(*err, core.ErrNotStarted) // Result asks for this, too
	returned = true
}

// finish records the result of copy i. The first success or panic decides the
// contest and cancels the other copies.
func (c *Contest[T]) finish(i int, val T, err error, loud bool) {
	late, cut := false, c.parentCut(i, err, loud)
	c.mu.Lock()
	c.running--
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
		c.cut = c.cut || cut
	}
	if trace.On {
		trace.Step(c, "Finish", trace.State{"closed": c.closed}, i)
	}
	c.mu.Unlock()
	if late {
		if trace.On {
			trace.Step(c, "Report", nil, i)
		}
		core.ReportAll(c.parent, c.hook, err)
	}
}

// parentCut reports whether copy i, whose function has just ended with err,
// failed after the end of the parent.
func (c *Contest[T]) parentCut(i int, err error, loud bool) bool {
	if trace.On {
		done := trace.Order()
		defer done()
	}
	cut := err != nil && c.parent.Err() != nil
	if trace.On {
		c.traceEnd(i, err, loud, cut)
	}
	return cut
}

// close decides the contest. c.mu is held.
func (c *Contest[T]) close() {
	c.closed = true
	c.cancel()
}

func (c *Contest[T]) setErr(i int, err error) {
	for len(c.errs) <= i {
		c.errs = append(c.errs, nil)
	}
	c.errs[i] = err
}

// CloseIfIdle ends the contest if every copy that started has failed, for a
// caller that starts no more copies after that.
func (c *Contest[T]) CloseIfIdle() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.running == 0 && !c.closed {
		c.close()
	}
}

// ReportFatal reports the panic that decided the contest, if one did. It is for
// a caller that cannot return the result, and must be called after every copy
// has ended.
func (c *Contest[T]) ReportFatal() { core.ReportAll(c.parent, c.hook, c.fatal) }

// Skip records that copy i never ran because the parent ended.
func (c *Contest[T]) Skip(i int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.setErr(i, core.NotStarted(core.Label(c.name, i), core.Canceled(c.parent)))
	}
	if trace.On {
		trace.Step(c, "Skip", trace.State{"closed": c.closed}, i)
	}
}

// Result returns the first success, or what went wrong. It must be called after
// every copy has ended.
func (c *Contest[T]) Result() (T, error) {
	var zero T
	if c.won {
		return c.val, nil
	}
	if c.fatal != nil {
		return zero, core.MarkRan(true, c.fatal)
	}
	errs := slices.DeleteFunc(c.errs, func(err error) bool { return err == nil })
	ran := slices.ContainsFunc(errs, func(err error) bool { return !errors.Is(err, core.ErrNotStarted) })
	if c.cut { // and not only a parent that ended after all the work
		all := errors.Join(errs...)
		if !errors.Is(all, c.parent.Err()) || !core.Matches(all, context.Cause(c.parent)) {
			errs = slices.Insert(errs, 0, core.Canceled(c.parent))
		}
	}
	if len(errs) == 1 {
		return zero, errs[0]
	}
	return zero, core.MarkRan(ran, errors.Join(errs...))
}
