package tick

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

var (
	// ErrPoolFull is returned by [Pool.TryGo] when the queue has no room.
	ErrPoolFull = errors.New("tick: pool is full")
	// ErrPoolClosed is in the error of a task given to a [Pool] after
	// [Pool.Shutdown] was called, and is the cancel cause of a task that
	// Shutdown had to cancel.
	ErrPoolClosed = errors.New("tick: pool is closed")
)

// Workers is the number of goroutines of a [Pool]. It must be at least 1.
type Workers int

// Queue is the number of tasks that can wait in a [Pool]. It can be 0, which
// makes [Pool.Go] wait for a free worker, and [Pool.TryGo] fail unless a worker
// waits for a task at that moment. A worker that has just started or has just
// finished a task may not do so yet, so leave some room in the queue for TryGo.
type Queue int

// Pool runs tasks on a fixed number of goroutines, with a bounded queue. Use it
// for work that outlives the call that starts it, and [Run] for everything
// else. Its methods are safe for concurrent use.
//
// The owner must call [Pool.Shutdown] to end the goroutines.
type Pool struct {
	name    string
	queue   chan job
	closing chan struct{} // closed by the first Shutdown
	close   func()
	gate    gate // closes queue
	drain

	workers []poolWorker
	live    atomic.Int64 // the last worker closes idle
}

// job is a poolTask of any result type.
type job interface{ run(*Pool, *poolWorker) }

// poolWorker holds the cancel of its current task, so that Shutdown can reach it,
// and the counts of its tasks, which only the worker itself writes.
type poolWorker struct {
	pool   *Pool
	mu     sync.Mutex
	cancel context.CancelCauseFunc

	started, completed, failed atomic.Int64

	_ [80]byte // to 128 bytes, so that no two workers write to one cache line
}

func (w *poolWorker) set(cancel context.CancelCauseFunc) {
	w.mu.Lock()
	w.cancel = cancel
	w.mu.Unlock()
}

func (w *poolWorker) stop(cause error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.cancel != nil {
		w.cancel(cause)
	}
}

// NewPool starts a pool. The name is the name of all its tasks, in panics and
// for the [Hook]. NewPool panics if workers is below 1 or queue below 0.
func NewPool(name string, workers Workers, queue Queue) *Pool {
	if workers < 1 {
		panic(fmt.Sprintf("tick: workers must be at least 1, got %d", int(workers)))
	}
	if queue < 0 {
		panic(fmt.Sprintf("tick: queue must be at least 0, got %d", int(queue)))
	}
	p := &Pool{
		name:    name,
		queue:   make(chan job, queue),
		closing: make(chan struct{}),
		workers: make([]poolWorker, workers),
		drain:   newDrain(),
	}
	p.close = sync.OnceFunc(func() {
		close(p.closing)
		p.leave()
	})
	p.gate.open()
	p.live.Store(int64(workers))
	for i := range p.workers {
		w := &p.workers[i]
		w.pool = p
		go keep(w, struct{}{})
	}
	return p
}

// PoolStats is a count of the tasks of a [Pool], from [Pool.Stats].
type PoolStats struct {
	// Running is the number of tasks that run now.
	Running int
	// Queued is the number of tasks in the queue.
	Queued int
	// Completed is the number of tasks that ran and returned no error.
	Completed int64
	// Failed is the number of tasks that ran and ended with an error, a panic or
	// runtime.Goexit.
	Failed int64
}

// Stats counts the tasks of the pool. A task that never started, because its
// context ended or the pool was closed, is in none of the counts.
//
// The numbers are read one after the other, so while the pool is busy they are
// only approximate together; a task can be in Running and in Completed at the
// same moment. After [Pool.Shutdown] has returned they are exact. A task that
// a caller has seen end, for example when [Task.Wait] returned, is counted.
func (p *Pool) Stats() PoolStats {
	var s PoolStats
	// Read what ended before what started, so that Running is never below 0.
	for i := range p.workers {
		s.Completed += p.workers[i].completed.Load()
		s.Failed += p.workers[i].failed.Load()
	}
	var started int64
	for i := range p.workers {
		started += p.workers[i].started.Load()
	}
	// Tasks that start while this reads would add up to more than the workers.
	s.Running = min(int(started-s.Completed-s.Failed), len(p.workers))
	s.Queued = len(p.queue)
	return s
}

// Go adds f to the queue, and waits while the queue is full.
//
// ctx covers the whole life of the task. If it ends while the task waits, f
// never runs; if it ends later, the context of f is canceled. For work that
// must survive the caller, such as a request that has been answered, pass
// [context.WithoutCancel].
//
// The returned task can be ignored: a panic is always reported through
// [Hook.Panicked] or the log. An ordinary error is only in the task and in
// [Hook.TaskEnd].
func (p *Pool) Go[T any](ctx context.Context, f func(context.Context) (T, error)) *Task[T] {
	t := newPoolTask(p, ctx, f)
	if err := p.submit(ctx, t, true); err != nil {
		t.refuse(p, err)
	}
	return &t.Task
}

// TryGo is like [Pool.Go], but returns [ErrPoolFull] instead of waiting. The
// task is nil if the error is not.
func (p *Pool) TryGo[T any](ctx context.Context, f func(context.Context) (T, error)) (*Task[T], error) {
	t := newPoolTask(p, ctx, f)
	if err := p.submit(ctx, t, false); err != nil {
		return nil, notStarted(p.name, err)
	}
	return &t.Task, nil
}

func (p *Pool) submit(ctx context.Context, t job, wait bool) error {
	if ctx.Err() != nil {
		return canceled(ctx)
	}
	select {
	case <-p.closing:
		return ErrPoolClosed
	default:
	}
	if !p.gate.enter() {
		return ErrPoolClosed
	}
	defer p.leave()
	select {
	case p.queue <- t: // the common case, and cheaper than the select below
		return nil
	default:
	}
	if !wait {
		return ErrPoolFull
	}
	select {
	case p.queue <- t:
		return nil
	case <-ctx.Done():
		return canceled(ctx)
	case <-p.closing:
		return ErrPoolClosed
	}
}

// leave closes the queue once the pool is closing and no caller can send.
func (p *Pool) leave() {
	if p.gate.leave() {
		close(p.queue)
	}
}

// Shutdown stops the pool. New tasks are refused with [ErrPoolClosed]; tasks
// in the queue still run. Shutdown returns nil when all of them have ended.
//
// If ctx ends first, Shutdown cancels the running tasks and drops the queued
// ones. It still waits for the running tasks, so that no goroutine is left
// behind, and returns an error if there were any tasks to cancel or drop.
//
// Shutdown can be called more than once, and each call returns an error if one
// of them cut work. A task of the pool must not call it,
// since it would wait for itself.
func (p *Pool) Shutdown(ctx context.Context) error {
	p.close()
	return p.await(ctx, fmt.Sprintf("pool %q", p.name), ErrPoolClosed, func() {
		for i := range p.workers {
			p.workers[i].stop(ErrPoolClosed)
		}
	})
}

func (w *poolWorker) work(struct{}) {
	for t := range w.pool.queue {
		t.run(w.pool, w)
	}
}

func (w *poolWorker) ended() {
	if w.pool.live.Add(-1) == 0 {
		close(w.pool.idle)
	}
}

// poolTask is the task and all it needs to run, in one allocation.
type poolTask[T any] struct {
	Task[T]
	ctx  context.Context
	hook *Hook
	f    func(context.Context) (T, error)
}

func newPoolTask[T any](p *Pool, ctx context.Context, f func(context.Context) (T, error)) *poolTask[T] {
	return &poolTask[T]{ctx: ctx, hook: hookFrom(ctx), f: f}
}

func (t *poolTask[T]) run(p *Pool, w *poolWorker) {
	if t.ctx.Err() != nil {
		t.refuse(p, canceled(t.ctx))
		return
	}
	if p.ctx.Err() != nil {
		p.noteCut()
		t.refuse(p, context.Cause(p.ctx))
		return
	}
	defer t.settle(w)
	w.started.Add(1)
	var ctx context.Context
	if t.ctx.Done() == nil {
		// Only the pool can cancel this task, so it needs no context of its own.
		ctx = &valuesContext{Context: p.ctx, values: t.ctx}
	} else {
		var cancel context.CancelCauseFunc
		ctx, cancel = context.WithCancelCause(t.ctx)
		defer cancel(nil)
		w.set(cancel)
		defer w.set(nil)
		if p.ctx.Err() != nil { // Shutdown may have missed the new cancel
			cancel(ErrPoolClosed)
		}
	}
	exec(ctx, t.hook, p.name, single, t.f, &t.val, &t.err)
}

func (t *poolTask[T]) settle(w *poolWorker) {
	defer t.release() // deferred, since Hook.Panicked may call runtime.Goexit
	w.pool.noteCut()
	// Count before release, which wakes the callers that wait for the task.
	if t.err != nil {
		w.failed.Add(1)
		t.hook.reportAll(t.ctx, t.err)
	} else {
		w.completed.Add(1)
	}
}

func (t *poolTask[T]) refuse(p *Pool, reason error) {
	t.err = notStarted(p.name, reason)
	t.release()
}

// release finishes the task. The caller may keep it, so it must not keep what f
// and ctx hold.
func (t *poolTask[T]) release() {
	t.f, t.ctx = nil, nil
	t.finish()
}

// valuesContext is canceled like Context, and has the values of both.
type valuesContext struct {
	context.Context
	values context.Context
}

func (c *valuesContext) Value(key any) any {
	if v := c.values.Value(key); v != nil {
		return v
	}
	return c.Context.Value(key)
}
