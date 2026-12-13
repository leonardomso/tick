// Package batch joins many small calls into a few large calls. Each caller
// still gets its own result.
//
// Use it if many callers each write one row at the same time, and the service can take
// many rows in one call. Each caller uses [Batcher.Do] as if it made the call alone.
// The owner uses [Batcher.Shutdown] when the program stops, so that no item is lost.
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

// Policy says when a [Batcher] starts a batch, and how many run at the same time.
type Policy struct {
	// MaxSize is the largest number of items in one batch. It must be at least 1.
	MaxSize int
	// MaxWait is how long the first item of a batch waits for others. With 0, a
	// batch starts as soon as Limit allows. Then items wait for each other only
	// while other batches run.
	MaxWait time.Duration
	// Limit is the largest number of batches that run at the same time. It must be
	// at least 1.
	Limit tick.Limit
	// WaitForAnswer makes [Batcher.Do] wait for the result of a batch that has started, also
	// if ctx ends. Use it if a caller must know what happened to its item, such as a write
	// that others read. Do then returns late if f is slow. f can set a deadline itself.
	WaitForAnswer bool
	// Values says which values the context of a batch has. The default is [NoValues].
	Values Values
}

// Values says which values the context of a batch has, next to its [tick.Hook].
type Values uint8

const (
	// NoValues gives a batch no values, because it belongs to several callers.
	NoValues Values = iota
	// FirstCaller gives a batch the values of the first caller that still waits when the
	// batch starts, such as the trace of its request. It takes neither the cancel nor the
	// deadline of that caller.
	//
	// The batch also has the items of the others. So f must not take a user, a tenant or a
	// permission from the context. Put them in the item.
	FirstCaller
)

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
	stay  bool // WaitForAnswer
	first bool // Values is FirstCaller
	drain *core.Drain

	mu      sync.Mutex
	current *batch[T, R] // takes new items
	due     bool         // current may start
	timer   *time.Timer  // makes current due
	ready   []*batch[T, R]
	running int
	hint    int // size of the last batch
	closed  bool
	watched bool           // a Shutdown has canceled the batches, and looks for stuck ones
	active  []*batch[T, R] // a goroutine has them
}

type batch[T, R any] struct {
	items    []T
	contexts []context.Context // of the callers, until the start; nil with NoValues
	values   context.Context   // of the batch; nil with NoValues
	canceled []int             // callers that left before the start
	position []int             // index in results for each caller; nil if unchanged
	callers  int
	opened   time.Time
	started  bool
	hook     *tick.Hook
	place    int // index in Batcher.active

	results []R
	err     error
	done    chan struct{}
}

// New returns a batcher that calls f with the items of one batch. f must return one
// result for each item, in the same order. The callers read the results after f
// has returned, so f must not use that slice again. The name appears in panics and
// in the [tick.Hook].
//
// New panics if f is nil, or if policy.MaxSize or policy.Limit is below 1. It also
// panics if policy.MaxWait is below 0, or above 0 and below 1us, because such a number
// has no unit.
func New[T, R any](name string, f func(context.Context, []T) ([]R, error), policy Policy) *Batcher[T, R] {
	core.CheckFunc("batch.New", f == nil)
	core.CheckLimit(int(policy.Limit))
	if policy.MaxSize < 1 {
		panic(fmt.Sprintf("tick: batch.Policy.MaxSize must be at least 1, got %d", policy.MaxSize))
	}
	if policy.MaxWait < 0 {
		panic(fmt.Sprintf("tick: batch.Policy.MaxWait must be at least 0, got %v", policy.MaxWait))
	}
	core.CheckTime("batch.Policy.MaxWait", policy.MaxWait)
	if policy.Values > FirstCaller {
		panic(fmt.Sprintf("tick: batch.Policy.Values must be NoValues or FirstCaller, got %d", policy.Values))
	}
	b := &Batcher[T, R]{
		name:  name,
		f:     f,
		size:  policy.MaxSize,
		wait:  policy.MaxWait,
		limit: int(policy.Limit),
		stay:  policy.WaitForAnswer,
		first: policy.Values == FirstCaller,
		drain: core.NewDrain(ErrClosed, 1), // the batcher itself, until Shutdown
	}
	return b
}

// Do adds item to a batch, waits for the batch, and returns the result for
// item. If the batch fails, each of its callers gets the error. A panic of the
// batch is also reported, through [tick.Hook] or the log.
//
// If ctx ends before the batch starts, Do removes item, and the error matches
// [tick.ErrNotStarted]. If ctx ends later, Do returns at once, and nobody knows what
// happens to item. The batch continues with item in it, because other callers need it. With
// WaitForAnswer of the [Policy], Do waits for the result instead. So an error that does not
// match ErrNotStarted is then always that of the batch.
//
// One batch serves several callers, so its context has no values of ctx, unless Values of
// the Policy says so. It has the [tick.Hook] of the first caller, which observes the batch
// and the tasks that it starts.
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
		b.traceGiveUp(c, i)
		stays, err := b.abandon(ctx, c, i)
		if err != nil {
			return zero, err
		}
		if stays {
			<-c.done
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
		b.traceClosed()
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
		if b.size > 1 { // a batch of one item is full at once, so it needs no timer
			b.schedule(c)
		}
	}
	i := len(c.items)
	c.items = append(c.items, item)
	c.callers++
	if b.first {
		c.contexts = append(c.contexts, ctx)
	}
	if len(c.items) == b.size {
		b.ready = append(b.ready, b.take())
	}
	b.startNext()
	b.callerStep("Add", c, i)
	return c, i, nil
}

// abandon removes the caller from its batch. It returns no error if the batch has
// just finished, so that a result is not thrown away. If stays is true, the caller has to
// wait for the batch.
func (b *Batcher[T, R]) abandon(ctx context.Context, c *batch[T, R], i int) (stays bool, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	early := !c.started
	if early {
		b.remove(c, i)
	}
	b.callerStep("Abandon", c, i)
	if early {
		return false, core.NotStarted(b.name, core.Canceled(ctx))
	}
	if b.stay {
		return true, nil
	}
	select {
	case <-c.done:
		return false, nil
	default:
		return false, fmt.Errorf("tick: batch %q is still running: %w", b.name, core.Canceled(ctx))
	}
}

// remove takes the ith caller out of c, which has not started. If c was full and
// nobody is left, c goes too. Otherwise such batches would fill the memory while f
// hangs. The current batch stays, because it still takes items. b.mu is held.
func (b *Batcher[T, R]) remove(c *batch[T, R], i int) {
	c.canceled = append(c.canceled, i)
	var none T
	c.items[i] = none // the batch may wait for a long time
	if b.first {
		c.contexts[i] = nil //nolint:fatcontext // it only forgets one
	}
	c.callers--
	if c.callers > 0 {
		return
	}
	if at := slices.Index(b.ready, c); at >= 0 {
		b.ready = slices.Delete(b.ready, at, at+1)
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
	b.step("Expire")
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
	var c *batch[T, R]
	defer func() {
		if c != nil { // f called runtime.Goexit
			b.mu.Lock()
			defer b.mu.Unlock()
			b.forget(c)
		}
	}()
	for c = b.next(nil); c != nil; c = b.next(c) {
		b.run(c)
	}
}

// Ended has nothing to do.
func (*worker[T, R]) Ended() {} // next has already counted it

// forget takes c out of active. b.mu is held.
func (b *Batcher[T, R]) forget(c *batch[T, R]) {
	end := len(b.active) - 1
	b.active[c.place] = b.active[end]
	b.active[c.place].place = c.place
	b.active[end] = nil
	b.active = b.active[:end]
}

// next returns the batch to run, or nil if this goroutine must end. last is the batch that
// it has run, or nil.
func (b *Batcher[T, R]) next(last *batch[T, R]) *batch[T, R] {
	b.mu.Lock()
	defer b.mu.Unlock()
	if last != nil {
		b.forget(last)
	}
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
		b.step("Take")
		b.leave()
		return nil
	}
	c.started = true
	c.place = len(b.active)
	b.active = append(b.active, c)
	c.chooseValues()
	c.compact()
	b.traceTake(c)
	return c
}

// leave tells Shutdown that nothing is left, if that is so. b.mu is held, so running
// counts the goroutines, and they need no counter of the drain.
func (b *Batcher[T, R]) leave() {
	if b.closed && b.running == 0 {
		b.drain.Leave()
	}
}

// chooseValues takes the values and the hook of the first caller that still waits.
func (c *batch[T, R]) chooseValues() {
	for _, ctx := range c.contexts {
		if ctx != nil {
			c.values, c.hook = ctx, core.HookFrom(ctx) //nolint:fatcontext // the loop ends here
			break
		}
	}
	c.contexts = nil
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
	done := trace.Order()
	empty := c.callers == 0
	dropped := !empty && !b.drain.Start()
	b.traceCheck(done, c, empty, dropped)
	if empty {
		return
	}
	if dropped {
		c.err = core.NotStarted(b.name, ErrClosed)
		return
	}
	ctx := b.context(c)
	defer func() {
		done := trace.Order()
		b.drain.End(c.err)
		b.traceSettle(done, c)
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

// context returns the context of c.
func (b *Batcher[T, R]) context(c *batch[T, R]) context.Context {
	switch {
	case c.values != nil: // it has the hook too
		return &core.ValuesContext{Context: b.drain.Ctx, Values: c.values}
	case c.hook == nil:
		return b.drain.Ctx
	}
	return tick.WithHook(b.drain.Ctx, c.hook)
}

// watch looks for stuck batches after a cancel. Each batch has its own hook, so each one
// has its own watch. If another Shutdown does that already, watch returns none.
func (b *Batcher[T, R]) watch() []*core.Watch {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.watched {
		return nil
	}
	b.watched = true
	watches := make([]*core.Watch, len(b.active))
	for i, c := range b.active {
		watches[i] = core.WatchStuck(b.context(c), c.hook, func() []string {
			select {
			case <-c.done:
				return nil
			default:
				return []string{b.name}
			}
		})
	}
	return watches
}

// Shutdown stops the batcher. It refuses new items with [ErrClosed], and runs
// the items that wait at once. It returns nil when all batches have ended.
//
// If ctx ends first, Shutdown cancels the running batches and drops the others.
// It still waits for the running ones. It returns an error if it dropped a
// batch, or if a batch failed after the cancel. A batch that still returns
// without an error was not cut. If all of them do, Shutdown returns nil. If a
// batch ignores the cancel, Stuck of its [tick.Hook] gets the name of the batcher.
//
// You can call Shutdown more than once. Each call returns an error if one of
// them cut work. The function of the batcher must not call it, because it would
// wait for itself.
func (b *Batcher[T, R]) Shutdown(ctx context.Context) error {
	b.mu.Lock()
	first := !b.closed
	if first {
		b.closed = true
		if b.current != nil {
			b.ready = append(b.ready, b.take())
			b.startNext()
		}
	}
	b.step("Close")
	if first {
		b.leave()
	}
	b.mu.Unlock()
	var watches []*core.Watch
	err := b.drain.Await(ctx, fmt.Sprintf("batcher %q", b.name), func() { watches = b.watch() })
	for _, w := range watches {
		w.Stop()
	}
	return err
}
