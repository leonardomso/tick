package group

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

// ErrClosed is tick.ErrClosed.
var ErrClosed = errors.New("tick: scope is closed")

// Scope is a group whose owner is not a function. Its body ends with the first call of
// Close. Until then, anybody can start a task at any time.
type Scope struct {
	group   *Group
	closing atomic.Bool   // a call of Close has started
	closed  chan struct{} // closed when err is final
	err     error
}

// Open is tick.Open.
func Open(ctx context.Context, limit int) *Scope {
	core.CheckLimit(limit)
	g := newGroup(ctx, limit, joinFailures)
	g.scope = true
	if trace.On {
		g.scheduler.ended = g.release
	}
	g.scheduler.ending = true // a worker ends at once, so that an idle scope holds no goroutine
	return &Scope{group: g, closed: make(chan struct{})}
}

// Group is the group of the scope.
func (s *Scope) Group() *Group { return s.group }

// Cancel is the method Cancel of tick.Scope.
func (s *Scope) Cancel() { s.group.outcome.halt() }

// Close is the method Close of tick.Scope.
func (s *Scope) Close(ctx context.Context) error {
	interrupt := func() { // not halt, since the owner must know that this cut work
		s.group.outcome.cancel(fmt.Errorf("%w: %w", ErrClosed, core.Canceled(ctx)))
	}
	if ctx.Err() != nil {
		interrupt()
	} else {
		stop := context.AfterFunc(ctx, interrupt)
		defer stop()
	}
	if s.closing.CompareAndSwap(false, true) {
		s.finish()
	}
	<-s.closed
	return s.err
}

// finish ends the group. Its work is deferred, because a cleanup can call runtime.Goexit.
func (s *Scope) finish() {
	defer func() {
		s.err = s.group.outcome.result()
		close(s.closed)
	}()
	_ = s.group.Finish(nil) // the same error
}
