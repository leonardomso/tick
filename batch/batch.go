// Package batch joins many small calls into a few large calls. Each caller
// still gets its own result.
package batch

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

// ErrClosed is in the error of [Batcher.Do] after [Batcher.Shutdown]. It is
// also the cancel cause of a batch that Shutdown had to cancel.
var ErrClosed = errors.New("tick: batcher is closed")

// MaxSize is the largest number of items in one batch. It must be at least 1.
type MaxSize int

// MaxWait is how long the first item of a batch waits for others. With 0, a
// batch starts as soon as the limit allows. Then items wait for each other only
// while other batches run.
type MaxWait time.Duration

// Batcher joins many small calls into a few large calls. Its methods are safe
// for concurrent use.
//
// It has no goroutine while it has no work. The owner must call
// [Batcher.Shutdown] to end the batches that remain.
type Batcher[T, R any] struct {
	name  string
	f     func(context.Context, []T) ([]R, error)
	size  int
	wait  time.Duration
	limit int
	drain *core.Drain

	mu      sync.Mutex
	current *batch[T, R] // takes new items
	due     bool         // current may start
	timer   *time.Timer  // makes current due
	ready   []*batch[T, R]
	running int
	hint    int // size of the last batch
	closed  bool
}

type batch[T, R any] struct {
	items    []T
	canceled []int // callers that left before the start
	position []int // index in results for each caller; nil if unchanged
	callers  int
	opened   time.Time
	started  bool
	hook     *tick.Hook

	results []R
	err     error
	done    chan struct{}
}

// New returns a batcher that calls f with at most size items. f must return one
// result for each item, in the same order. The callers read the results after f
// has returned, so f must not use that slice again. At most limit calls of f run
// at the same time. The name appears in panics and in the [tick.Hook].
//
// New panics if size or limit is below 1, or if wait is below 0.
func New[T, R any](name string, f func(context.Context, []T) ([]R, error), size MaxSize, wait MaxWait, limit tick.Limit) *Batcher[T, R] {
	core.CheckLimit(int(limit))
	if size < 1 {
		panic(fmt.Sprintf("tick: batch size must be at least 1, got %d", int(size)))
	}
	if wait < 0 {
		panic(fmt.Sprintf("tick: batch wait must be at least 0, got %v", time.Duration(wait)))
	}
	b := &Batcher[T, R]{
		name:  name,
		f:     f,
		size:  int(size),
		wait:  time.Duration(wait),
		limit: int(limit),
		drain: core.NewDrain(),
	}
	return b
}

// Do adds item to a batch, waits for the batch, and returns the result for
// item. If the batch fails, each of its callers gets the error. A panic of the
// batch is also reported, through [tick.Hook] or the log.
//
// If ctx ends before the batch starts, Do removes item, and the error matches
// [tick.ErrNotStarted]. If ctx ends later, Do returns at once. The batch
// continues with item in it, because other callers need it.
//
// One batch serves several callers, so its context has no values of ctx. It has
// only the [tick.Hook] of the first caller, which observes the batch and the
// tasks that it starts.
func (b *Batcher[T, R]) Do(ctx context.Context, item T) (R, error) {
	var zero R
	if ctx.Err() != nil {
		return zero, core.NotStarted(b.name, core.Canceled(ctx))
	}
	c, i, err := b.add(ctx, item)
	if err != nil {
		return zero, err
	}
	select {
	case <-c.done:
	case <-ctx.Done():
		if trace.On { // nothing else looks at ctx, so its end can be logged here
			trace.Step(b, "EndContext", nil, c.caller(i))
			trace.Step(b, "GiveUp", nil, c.caller(i))
		}
		if err := b.abandon(ctx, c, i); err != nil {
			return zero, err
		}
	}
	if c.err != nil {
		return zero, c.err
	}
	if c.position != nil {
		i = c.position[i]
	}
	return c.results[i], nil
}

func (b *Batcher[T, R]) add(ctx context.Context, item T) (*batch[T, R], int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		if trace.On {
			b.step("Closed", trace.Name("c", new(int)))
		}
		return nil, 0, core.NotStarted(b.name, ErrClosed)
	}
	c := b.current
	if c == nil {
		c = &batch[T, R]{
			items: make([]T, 0, max(b.hint, 1)),
			hook:  core.HookFrom(ctx),
			done:  make(chan struct{}),
		}
		b.current = c
		b.schedule(c)
	}
	i := len(c.items)
	c.items = append(c.items, item)
	c.callers++
	if len(c.items) == b.size {
		b.ready = append(b.ready, b.take())
	}
	b.startNext()
	if trace.On {
		b.step("Add", c.caller(i))
	}
	return c, i, nil
}

// abandon removes the caller from its batch. It returns nil if the batch has
// just finished, so that a result is not thrown away.
func (b *Batcher[T, R]) abandon(ctx context.Context, c *batch[T, R], i int) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if trace.On {
		b.step("Abandon", c.caller(i))
	}
	if !c.started {
		c.canceled = append(c.canceled, i)
		var none T
		c.items[i] = none // the batch may wait for a long time
		c.callers--
		return core.NotStarted(b.name, core.Canceled(ctx))
	}
	select {
	case <-c.done:
		return nil
	default:
		return fmt.Errorf("tick: batch %q is still running: %w", b.name, core.Canceled(ctx))
	}
}

// schedule decides when the new batch c may start. b.mu is held.
func (b *Batcher[T, R]) schedule(c *batch[T, R]) {
	if b.wait == 0 {
		b.due = true
		return
	}
	c.opened = time.Now()
	if b.timer == nil {
		b.timer = time.AfterFunc(b.wait, b.expire)
	} else {
		b.timer.Reset(b.wait)
	}
}

func (b *Batcher[T, R]) expire() {
	b.mu.Lock()
	defer b.mu.Unlock()
	// The timer may be late and belong to a batch that is gone. The current one
	// has then set it again.
	if b.current != nil && time.Since(b.current.opened) >= b.wait {
		b.due = true
		b.startNext()
	}
	if trace.On {
		b.step("Expire")
	}
}

// take closes the current batch to new items. b.mu is held.
func (b *Batcher[T, R]) take() *batch[T, R] {
	c := b.current
	b.current, b.due, b.hint = nil, false, len(c.items)
	if b.timer != nil {
		b.timer.Stop()
	}
	return c
}

// startNext starts a goroutine if there is a batch to run and the limit allows
// it. Otherwise a running goroutine picks the batch up later, and until then a
// batch that is due still takes items. b.mu is held.
func (b *Batcher[T, R]) startNext() {
	if b.running < b.limit && (len(b.ready) > 0 || b.due) {
		b.running++
		go core.Keep((*worker[T, R])(b), struct{}{})
	}
}

// worker is the goroutine of a Batcher that runs batches.
type worker[T, R any] Batcher[T, R]

// Work runs batches until next has none.
func (w *worker[T, R]) Work(struct{}) {
	b := (*Batcher[T, R])(w)
	for c := b.next(); c != nil; c = b.next() {
		b.run(c)
	}
}

// Ended has nothing to do.
func (*worker[T, R]) Ended() {} // next has already counted it

// next returns the batch to run, or nil if this goroutine must end.
func (b *Batcher[T, R]) next() *batch[T, R] {
	b.mu.Lock()
	defer b.mu.Unlock()
	var c *batch[T, R]
	switch {
	case len(b.ready) > 0:
		c = b.ready[0]
		b.ready[0] = nil
		b.ready = b.ready[1:]
	case b.due:
		c = b.take()
	default:
		b.running--
		if trace.On {
			b.step("Take")
		}
		b.checkIdle()
		return nil
	}
	c.started = true
	c.compact()
	if trace.On {
		trace.Step(b, "Take", trace.State{"sent": map[string]any{c.caller(0): c.kept(), "...": 0}, "running": b.running})
	}
	return c
}

// compact removes the items whose callers left.
func (c *batch[T, R]) compact() {
	if len(c.canceled) == 0 {
		return
	}
	gone := make([]bool, len(c.items))
	for _, i := range c.canceled {
		gone[i] = true
	}
	c.position = make([]int, len(c.items))
	kept := c.items[:0]
	for i, item := range c.items {
		c.position[i] = len(kept)
		if !gone[i] {
			kept = append(kept, item)
		}
	}
	clear(c.items[len(kept):])
	c.items = kept
}

func (b *Batcher[T, R]) run(c *batch[T, R]) {
	defer close(c.done)
	var done func()
	if trace.On {
		done = trace.Order()
	}
	empty, stopped := c.callers == 0, b.drain.Ctx.Err() != nil
	if trace.On {
		how := "run"
		switch {
		case empty:
			how = "empty"
		case stopped:
			how = "dropped"
		}
		trace.Step(b, "Check", nil, c.caller(0), how)
		done()
	}
	if empty {
		return
	}
	if stopped {
		b.drain.NoteCut(ErrClosed)
		c.err = core.NotStarted(b.name, ErrClosed)
		return
	}
	ctx := b.drain.Ctx
	if c.hook != nil {
		ctx = tick.WithHook(ctx, c.hook)
	}
	defer func() {
		var done func()
		if trace.On {
			done = trace.Order()
		}
		b.drain.NoteCut(c.err)
		if trace.On {
			trace.Step(b, "FunctionEnds", nil, c.caller(0), ending(c.err))
			trace.Step(b, "Settle", nil, c.caller(0), c.err != nil)
			done()
		}
		c.items = nil // a caller may take long to read its result
		core.ReportAll(ctx, c.hook, c.err)
	}()
	core.Exec(ctx, c.hook, b.name, core.Single, func(ctx context.Context) ([]R, error) {
		results, err := b.f(ctx, c.items)
		if err == nil && len(results) != len(c.items) {
			//nolint:err113 // a bug in f, so nobody can act on it
			err = fmt.Errorf("tick: batch %q returned %d results for %d items", b.name, len(results), len(c.items))
		}
		return results, err
	}, &c.results, &c.err)
}

// checkIdle tells Shutdown that nothing is left. b.mu is held.
func (b *Batcher[T, R]) checkIdle() {
	if b.closed && b.running == 0 {
		close(b.drain.Idle)
	}
}

// step records a step of models/batch, with the fields that it changed. b.mu is
// held.
func (b *Batcher[T, R]) step(action string, params ...any) {
	current, ready := "none", make([]string, len(b.ready))
	if b.current != nil {
		current = b.current.caller(0)
	}
	for i, c := range b.ready {
		ready[i] = c.caller(0)
	}
	trace.Step(b, action, trace.State{
		"closed": b.closed, "current": current, "due": b.due, "ready": ready, "running": b.running,
	}, params...)
}

// caller is the name of the ith caller of c in models/batch. A batch has the name
// of its first caller.
func (c *batch[T, R]) caller(i int) string {
	type place struct {
		c *batch[T, R]
		i int
	}
	return trace.Name("c", place{c, i})
}

// kept has the names of the callers of c in the order of its items.
func (c *batch[T, R]) kept() []string {
	names := make([]string, len(c.items))
	for i := range c.position {
		if !slices.Contains(c.canceled, i) {
			names[c.position[i]] = c.caller(i)
		}
	}
	for i := range names {
		if c.position == nil {
			names[i] = c.caller(i)
		}
	}
	return names
}

// ending is the word of models/batch for the end of a function with err.
func ending(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, core.ErrGoexit):
		return "goexit"
	case errors.Is(err, ErrClosed):
		return "stopped"
	}
	return "failed"
}

// Shutdown stops the batcher. It refuses new items with [ErrClosed], and runs
// the items that wait at once. It returns nil when all batches have ended.
//
// If ctx ends first, Shutdown cancels the running batches and drops the others.
// It still waits for the running ones. It returns an error if it dropped a
// batch, or if a batch failed after the cancel. A batch that still returns
// without an error was not cut. If all of them do, Shutdown returns nil.
//
// You can call Shutdown more than once. Each call returns an error if one of
// them cut work. The function of the batcher must not call it, because it would
// wait for itself.
func (b *Batcher[T, R]) Shutdown(ctx context.Context) error {
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		if b.current != nil {
			b.ready = append(b.ready, b.take())
			b.startNext()
		}
		if trace.On {
			b.step("Close")
		}
		b.checkIdle()
	} else if trace.On {
		b.step("Close")
	}
	b.mu.Unlock()
	return b.drain.Await(ctx, fmt.Sprintf("batcher %q", b.name), ErrClosed, func() {})
}
