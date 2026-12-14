package group

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/leonardomso/tick/internal/core"
)

// ErrClosed is tick.ErrClosed.
var ErrClosed = errors.New("tick: scope is closed")

// UnfinishedError is tick.UnfinishedError.
type UnfinishedError struct {
	// Running has the names of the tasks that still run, also of loops. It is empty if the
	// tasks that are left have not started yet.
	Running []string
}

// Error returns the names.
func (e *UnfinishedError) Error() string {
	if len(e.Running) == 0 {
		return "tick: scope still has tasks that did not start"
	}
	names := make([]string, len(e.Running))
	for i, name := range e.Running {
		names[i] = strconv.Quote(name)
	}
	return "tick: scope still has tasks that run: " + strings.Join(names, ", ")
}

// Scope is a group whose owner is not a function. Its body ends with the first call of
// Close or Drain. Until then, anybody can start a task at any time.
//
// A call of Close or Drain has three steps: refuse, wait and finish. Refuse and the work of
// finish happen once. Each call waits on its own, so that a Drain can give up.
type Scope struct {
	group   *Group
	refused sync.Once
	empty   chan struct{} // closed when the last task has ended, after refuse
	closing atomic.Bool   // a call runs the cleanups, or has run them
	closed  chan struct{} // closed when err is final. Not a sync.Once, whose wait stops the clock of a synctest bubble
	err     error
	stuck   sharedWatch
}

// Open is tick.Open.
func Open(ctx context.Context, limit int) *Scope {
	core.CheckLimit(limit)
	g := newGroup(ctx, limit, joinFailures)
	s := &Scope{group: g, empty: make(chan struct{}), closed: make(chan struct{})}
	g.scope = true
	g.scheduler.ended = func(cause error) {
		g.release(cause)
		close(s.empty)
	}
	g.scheduler.waits = true
	g.scheduler.ending = true // a worker ends at once, so that an idle scope holds no goroutine
	return s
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
	s.refuse()
	stepOutside("Waits", "close")
	s.wait(nil)
	err := s.finish()
	stepOutside("Returns", "close")
	return err
}

// Drain is the method Drain of tick.Scope.
func (s *Scope) Drain(ctx context.Context) error {
	s.refuse()
	stepOutside("Waits", "drain")
	if !s.wait(ctx.Done()) {
		running, last := s.group.scheduler.unfinished()
		if !last {
			return s.giveUp(running, core.Canceled(ctx))
		}
		<-s.empty
	}
	err := s.finish()
	stepOutside("Returns", "drain")
	return err
}

// giveUp returns the error of a Drain that does not wait any longer. running comes from a
// look before it. So a task that fails in between is in the error twice, and not missing.
func (s *Scope) giveUp(running []string, reason error) error {
	err := fmt.Errorf("%w: %w", &UnfinishedError{Running: running}, reason)
	if failures := s.group.outcome.giveUp(); failures != nil {
		return errors.Join(err, failures)
	}
	return err
}

// refuse ends the body, so that no new task comes. When it returns, this is true for each
// call, and not only for the first one.
func (s *Scope) refuse() {
	s.refused.Do(func() {
		s.group.endBody(nil)
		if s.group.scheduler.end() {
			close(s.empty)
		}
	})
}

// wait waits for the last task. It reports false if giveUp was first. After a cancel it
// names the tasks that ignore that.
func (s *Scope) wait(giveUp <-chan struct{}) bool {
	canceled := s.group.outcome.ctx.Done()
	for {
		select {
		case <-s.empty:
			return true
		case <-giveUp:
			return false
		case <-canceled:
			canceled = nil // once
			s.stuck.enter(s.group)
			defer s.stuck.leave() //nolint:revive,gocritic // at most once
		}
	}
}

// finish runs the cleanups after the last task, if no other call does it, and returns the
// final error.
func (s *Scope) finish() error {
	if s.closing.CompareAndSwap(false, true) {
		s.clean()
	}
	<-s.closed
	return s.err
}

// clean is the end of the scope. Its last work is deferred, because a cleanup can call
// runtime.Goexit.
func (s *Scope) clean() {
	defer func() {
		s.err = s.group.outcome.result()
		close(s.closed)
	}()
	s.stuck.stop()
	s.group.complete()
}

// sharedWatch looks for stuck tasks while at least one call waits after a cancel. The calls
// share one [core.Watch], so that the hook gets each task once.
type sharedWatch struct {
	mu      sync.Mutex
	waiting int
	watch   *core.Watch // nil if it must still start. It stays after it has looked, because it looks only once
}

func (w *sharedWatch) enter(g *Group) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.waiting++
	if w.watch == nil && len(g.names.Running()) > 0 { // often they have just ended
		w.watch = core.WatchStuck(g.outcome.ctx, g.hook, g.names.Running)
	}
}

// leave gives up the watch if no other call waits. A later call then starts it again. If the
// hook has a report at this moment, leave does not wait for it, because a Drain must return.
func (w *sharedWatch) leave() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.waiting--
	if w.waiting == 0 && w.watch.GiveUp() {
		w.watch = nil
	}
}

// stop waits for a report that still runs. Call it after the last task.
func (w *sharedWatch) stop() {
	w.mu.Lock()
	watch := w.watch
	w.watch = nil // only one of leave and stop may end it
	w.mu.Unlock()
	watch.Stop() // without the lock, because the hook can block
}
