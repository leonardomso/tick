// Package contest holds what Race and Hedge share: copies of a task of which the
// first success wins.
package contest

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

// Contest runs copies of a task until one succeeds. [Contest.Go] starts each copy
// on a goroutine of its own, for Race. [Contest.Run] starts a copy after each
// delay, for Hedge. Use only one of the two.
//
// All methods are for the goroutine that called [Open].
type Contest[T any] struct {
	parent context.Context
	ctx    context.Context // ends when the contest is decided, or the parent ends
	cancel context.CancelFunc
	hook   *core.Hook
	name   string
	drawn  bool // Result has all that it needs

	// Set by Run, and then read-only.
	delay    time.Duration
	attempts int
	f        func(context.Context) (T, error)

	mu     sync.Mutex
	live   int           // copies that run, and the one that waits for timer
	timer  *time.Timer   // starts the next copy. nil if no copy waits for it
	want   int           // await ends when live is below this. 0 if nobody waits
	wake   chan struct{} // with room for one value, so that leave never blocks
	closed bool          // decided: later results are dropped
	cut    bool          // a copy failed after the end of the parent
	won    bool
	val    T
	fatal  error   // the panic that decided
	errs   []error // failures, by copy
}

// Open starts a contest without copies. The copies get a context that derives from
// parent, and are named name[i] in errors. Defer [Contest.Close].
func Open[T any](parent context.Context, name string) *Contest[T] {
	c := &Contest[T]{parent: parent, hook: core.HookFrom(parent), name: name}
	c.ctx, c.cancel = context.WithCancel(parent) //nolint:gosec // halt calls it
	return c
}

// Go starts copy i when fewer than limit copies run. If the contest ends first, it
// records that the copy never ran.
func (c *Contest[T]) Go(i, limit int, f func(context.Context) (T, error)) {
	if c.start(i, limit) {
		go c.run(i, f)
	}
}

// Run runs f as copy 0, on the goroutine of the caller. Each time that delay passes,
// it starts one more copy, until there were attempts copies.
//
// It does not return if f calls runtime.Goexit in copy 0. Close then ends the
// contest.
func (c *Contest[T]) Run(delay time.Duration, attempts int, f func(context.Context) (T, error)) {
	c.delay, c.attempts, c.f = delay, attempts, f
	if c.start(0, 1) {
		c.run(0, f)
	}
}

// Result waits for the copies. It returns the first success, or what went wrong.
func (c *Contest[T]) Result() (T, error) {
	c.mu.Lock()
	// Without a timer no copy can come, and the copies see the end of ctx too.
	c.await(1, c.timer != nil)
	c.halt()
	c.trace("Halt")
	c.await(1, false)
	c.mu.Unlock()
	c.drawn = true
	return c.outcome()
}

// Close ends a contest of which nobody can return the result, because the goroutine
// of the caller ends. It waits for the copies, and reports the panic that decided.
// After Result it does nothing.
func (c *Contest[T]) Close() {
	if c.drawn {
		return
	}
	c.mu.Lock()
	c.halt()
	c.trace("Halt")
	c.await(1, false)
	c.mu.Unlock()
	core.ReportAll(c.parent, c.hook, c.fatal)
}

// start waits until fewer than limit copies are live, and then counts copy i. It
// reports false if the contest ended first.
func (c *Contest[T]) start(i, limit int) bool {
	c.mu.Lock()
	defer c.mu.Unlock() // deferred, because NotStarted calls methods of a user's error
	c.await(limit, true)
	if c.begin(i, 1) {
		return true
	}
	if !c.closed {
		c.setErr(i, core.NotStarted(core.Label(c.name, i), core.Canceled(c.parent)))
	}
	c.trace("Refuse", i)
	return false
}

// begin lets copy i run, and sets the timer for the one after it. It adds more to
// live, which is 0 if the copy was counted while it waited for the timer. It
// reports false if the contest has ended. c.mu is held.
func (c *Contest[T]) begin(i, more int) bool {
	done := trace.Order()
	if c.ctx.Err() != nil {
		done()
		return false
	}
	c.live += more
	if i+1 < c.attempts {
		c.live++
		c.timer = time.AfterFunc(c.delay, func() { c.next(i + 1) })
	}
	c.trace("Begin", i)
	done()
	return true
}

// next is the function of the timer for copy i.
func (c *Contest[T]) next(i int) {
	c.mu.Lock()
	c.timer = nil
	ok := c.begin(i, 0)
	if !ok {
		c.leave()
		c.trace("Refuse", i)
	}
	c.mu.Unlock()
	if ok {
		c.run(i, c.f)
	}
}

// await waits until fewer than n copies are live. With orOver it also ends when the
// context of the copies does. c.mu is held, but not during the wait.
func (c *Contest[T]) await(n int, orOver bool) {
	if c.live < n {
		return
	}
	var over <-chan struct{}
	if orOver {
		over = c.ctx.Done()
	}
	if c.wake == nil {
		c.wake = make(chan struct{}, 1)
	}
	c.want = n
	c.mu.Unlock()
	select {
	case <-c.wake:
		c.mu.Lock()
	case <-over:
		c.mu.Lock()
		if c.want == 0 { // leave was faster, and its value must not end the next wait
			<-c.wake
		}
		c.want = 0
	}
}

// leave says that a copy is no longer live. c.mu is held.
func (c *Contest[T]) leave() {
	c.live--
	if c.live == 1 && c.timer != nil {
		c.halt() // no copy runs, and a failure is no reason to start one
	}
	if c.live < c.want {
		c.want = 0
		c.wake <- struct{}{}
	}
}

// halt cancels the copies, and stops the timer. If the timer has just fired, next
// still runs, and sees the cancel. c.mu is held.
func (c *Contest[T]) halt() {
	c.cancel()
	if c.timer != nil && c.timer.Stop() {
		c.timer = nil
		c.leave()
	}
}

// run runs copy i.
func (c *Contest[T]) run(i int, f func(context.Context) (T, error)) {
	var val T
	var err error
	// Deferred, because Exec does not return when f calls runtime.Goexit.
	defer func() { c.finish(i, val, err) }()
	core.Exec(c.traceContext(i), c.hook, c.name, i, f, &val, &err)
}

// finish records the result of copy i. The first success or panic decides the
// contest and cancels the other copies.
func (c *Contest[T]) finish(i int, val T, err error) {
	loud := core.MeaningOf(c.parent, err) == core.NewPanic // before the lock, because it calls methods of err
	cut := c.traceEnd(trace.Order(), i, err, loud, err != nil && c.parent.Err() != nil)
	c.mu.Lock()
	if loud && c.closed { // nobody reads this one
		c.trace("Finish", i)
		c.mu.Unlock()
		defer c.leaveLate(i) // also if the hook calls runtime.Goexit
		c.trace("Report", i)
		core.ReportAll(c.parent, c.hook, err)
		return
	}
	defer c.mu.Unlock()
	switch {
	case c.closed:
	case loud:
		c.fatal = err
		c.close()
	case err == nil:
		c.won, c.val = true, val
		c.close()
	default:
		c.setErr(i, err)
		c.cut = c.cut || cut
	}
	c.leave()
	c.trace("Finish", i)
}

// leaveLate is leave for a copy whose panic was reported.
func (c *Contest[T]) leaveLate(i int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.leave()
	c.trace("Leave", i)
}

// close decides the contest. c.mu is held.
func (c *Contest[T]) close() {
	c.closed = true
	c.halt()
}

func (c *Contest[T]) setErr(i int, err error) {
	for len(c.errs) <= i {
		c.errs = append(c.errs, nil)
	}
	c.errs[i] = err
}

// outcome is the result, after every copy has left.
func (c *Contest[T]) outcome() (T, error) {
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
