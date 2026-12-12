package tick

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrBatcherClosed is in the error of [Batcher.Do] after [Batcher.Shutdown] was
// called, and is the cancel cause of a batch that Shutdown had to cancel.
var ErrBatcherClosed = errors.New("tick: batcher is closed")

// MaxSize is the largest number of items in one batch. It must be at least 1.
type MaxSize int

// MaxWait is how long the first item of a batch waits for others. 0 means that
// a batch starts as soon as the limit allows, and items gather only while other
// batches run.
type MaxWait time.Duration

// Batcher joins many small calls into few large ones. Its methods are safe for
// concurrent use.
//
// It has no goroutine while it is idle. The owner must call [Batcher.Shutdown]
// to end the batches that remain.
type Batcher[T, R any] struct {
	name  string
	f     func(context.Context, []T) ([]R, error)
	size  int
	wait  time.Duration
	limit int
	drain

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
	hook     *Hook

	results []R
	err     error
	done    chan struct{}
}

// NewBatcher returns a batcher that calls f with up to size items. f must
// return one result for each item, in the same order. At most limit calls of f
// run at the same time. The name is used in panics and for the [Hook].
//
// NewBatcher panics if size or limit is below 1, or wait below 0.
func NewBatcher[T, R any](name string, f func(context.Context, []T) ([]R, error), size MaxSize, wait MaxWait, limit Limit) *Batcher[T, R] {
	limit.check()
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
		drain: newDrain(),
	}
	return b
}

// Do adds item to a batch, waits for the batch, and returns the result for
// item. An error or a panic of the batch is returned to each of its callers,
// and a panic is also reported through [Hook.Panicked] or the log.
//
// If ctx ends before the batch starts, item is left out and the error matches
// [ErrNotStarted]. If ctx ends later, Do returns at once, but the batch goes on
// with item in it, since it serves other callers too. For the same reason the
// context of a batch has no values of ctx, except that the [Hook] of the first
// caller observes the batch and the tasks that it starts.
func (b *Batcher[T, R]) Do(ctx context.Context, item T) (R, error) {
	var zero R
	if ctx.Err() != nil {
		return zero, notStarted(b.name, canceled(ctx))
	}
	c, i, err := b.add(ctx, item)
	if err != nil {
		return zero, err
	}
	select {
	case <-c.done:
	case <-ctx.Done():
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
		return nil, 0, notStarted(b.name, ErrBatcherClosed)
	}
	c := b.current
	if c == nil {
		c = &batch[T, R]{
			items: make([]T, 0, max(b.hint, 1)),
			hook:  hookFrom(ctx),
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
	return c, i, nil
}

// abandon removes the caller from its batch. It returns nil if the batch has
// just finished, so that a result is not thrown away.
func (b *Batcher[T, R]) abandon(ctx context.Context, c *batch[T, R], i int) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !c.started {
		c.canceled = append(c.canceled, i)
		c.callers--
		return notStarted(b.name, canceled(ctx))
	}
	select {
	case <-c.done:
		return nil
	default:
		return fmt.Errorf("tick: batch %q is still running: %w", b.name, canceled(ctx))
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
		go keep(b, struct{}{})
	}
}

// work runs batches until next has none.
func (b *Batcher[T, R]) work(struct{}) {
	for c := b.next(); c != nil; c = b.next() {
		b.run(c)
	}
}

func (b *Batcher[T, R]) ended() {} // next has already counted it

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
		b.checkIdle()
		return nil
	}
	c.started = true
	c.compact()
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
	if c.callers == 0 {
		return
	}
	if b.ctx.Err() != nil {
		b.noteCut()
		c.err = notStarted(b.name, context.Cause(b.ctx))
		return
	}
	ctx := b.ctx
	if c.hook != nil {
		ctx = WithHook(ctx, c.hook)
	}
	defer func() {
		b.noteCut()
		c.items = nil // a caller may take long to read its result
		c.hook.reportAll(ctx, c.err)
	}()
	exec(ctx, c.hook, b.name, single, func(ctx context.Context) ([]R, error) {
		results, err := b.f(ctx, c.items)
		if err == nil && len(results) != len(c.items) {
			err = fmt.Errorf("tick: batch %q returned %d results for %d items", b.name, len(results), len(c.items))
		}
		return results, err
	}, &c.results, &c.err)
}

// checkIdle tells Shutdown that nothing is left. b.mu is held.
func (b *Batcher[T, R]) checkIdle() {
	if b.closed && b.running == 0 {
		close(b.idle)
	}
}

// Shutdown stops the batcher. New items are refused with [ErrBatcherClosed];
// the items that already wait are run at once. Shutdown returns nil when all
// batches have ended.
//
// If ctx ends first, Shutdown cancels the running batches and drops the others.
// It still waits for the running ones, and returns an error if there were any
// batches to cancel or drop.
//
// Shutdown can be called more than once, and each call returns an error if one
// of them cut work. The function of the batcher must not
// call it, since it would wait for itself.
func (b *Batcher[T, R]) Shutdown(ctx context.Context) error {
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		if b.current != nil {
			b.ready = append(b.ready, b.take())
			b.startNext()
		}
		b.checkIdle()
	}
	b.mu.Unlock()
	return b.await(ctx, fmt.Sprintf("batcher %q", b.name), ErrBatcherClosed, func() {})
}
