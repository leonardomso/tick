// Package pool runs tasks that continue after their caller returns. It has a
// fixed number of workers and a queue with a limit.
package pool

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

var (
	// ErrFull is returned by [Pool.TryGo] when the queue has no room.
	ErrFull = errors.New("tick: pool is full")
	// ErrClosed is in the error of a task that came after [Pool.Shutdown]. It
	// is also the cancel cause of a task that Shutdown had to cancel.
	ErrClosed = errors.New("tick: pool is closed")
)

// Workers is the number of goroutines of a [Pool]. It must be at least 1.
type Workers int

// Queue is the number of tasks that can wait in a [Pool]. It can be 0. Then
// [Pool.Go] waits for a free worker, and [Pool.TryGo] fails unless a worker is
// free at that moment. A worker needs a moment to become free after it starts
// and after each task. So leave some room in the queue if you use TryGo.
type Queue int

// Pool runs tasks on a fixed number of goroutines, with a queue that has a
// limit. Use it for work that continues after its caller returns. Use
// [tick.Run] for everything else. Its methods are safe for concurrent use.
//
// The owner must call [Pool.Shutdown] to end the goroutines.
type Pool struct {
	name    string
	queue   chan job
	closing chan struct{} // closed by the first Shutdown
	close   func()
	gate    core.Gate // closes queue
	drain   *core.Drain

	workers []poolWorker
	live    atomic.Int64 // the last worker closes idle
}

// job is a poolTask of any result type.
type job interface{ run(p *Pool, w *poolWorker) }

// poolWorker has the cancel of its current task, so that Shutdown can reach it.
// It also has the counts of its tasks, which only the worker itself writes.
type poolWorker struct {
	pool   *Pool
	mu     sync.Mutex
	cancel context.CancelCauseFunc

	started, completed, failed atomic.Int64

	_ [80]byte // to 128 bytes, so that no two workers write to one cache line
}

func (w *poolWorker) set(cancel context.CancelCauseFunc) {
	if trace.On {
		done := trace.Order()
		defer done()
		w.step(map[bool]string{true: "Register", false: "Unregister"}[cancel != nil])
	}
	w.mu.Lock()
	w.cancel = cancel
	w.mu.Unlock()
}

func (w *poolWorker) stop(cause error) {
	if trace.On {
		done := trace.Order()
		defer done()
		w.step("Stop")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.cancel != nil {
		w.cancel(cause)
	}
}

// mustStop reports whether Shutdown has canceled the work of the pool. action is
// the step of models/pool in which w looks.
func (w *poolWorker) mustStop(action string) bool {
	if trace.On {
		done := trace.Order()
		defer done()
	}
	ended := w.pool.drain.Ctx.Err() != nil
	if trace.On {
		w.step(action, !ended)
	}
	return ended
}

// step records a step of w for models/pool, where a worker is a number from 1.
func (w *poolWorker) step(action string, params ...any) {
	for i := range w.pool.workers {
		if w == &w.pool.workers[i] {
			trace.Step(w.pool, action, nil, append([]any{i + 1}, params...)...)
		}
	}
}

// New starts a pool. The name is the name of all its tasks, in panics and
// for the [tick.Hook]. New panics if workers is below 1 or queue below 0.
func New(name string, workers Workers, queue Queue) *Pool {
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
		drain:   core.NewDrain(),
	}
	p.close = sync.OnceFunc(func() {
		var done func()
		if trace.On {
			done = trace.Order()
		}
		close(p.closing)
		if trace.On {
			trace.Step(p, "Close", nil)
			done()
		}
		p.leave()
	})
	p.gate.Open()
	p.live.Store(int64(workers))
	for i := range p.workers {
		w := &p.workers[i]
		w.pool = p
		go core.Keep(w, struct{}{})
	}
	return p
}

// Stats is a count of the tasks of a [Pool], from [Pool.Stats].
type Stats struct {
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

// Stats counts the tasks of the pool. A task that never started is in none of
// the counts.
//
// Stats reads the numbers one after the other. So while the pool is busy they
// do not fit together exactly. For example, one task can be in Running and in
// Completed. They are exact after [Pool.Shutdown] has returned. A task is
// counted before [tick.Task.Wait] returns.
func (p *Pool) Stats() Stats {
	var s Stats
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
// never runs. If it ends later, the context of f is canceled. Some work must
// continue after its caller, for example after the answer to a request. For
// such work, pass [context.WithoutCancel].
//
// You can ignore the returned task. A panic is always reported, through
// [tick.Hook] or the log. An ordinary error is only in the task and in the
// TaskEnd function of the hook.
func (p *Pool) Go[T any](ctx context.Context, f func(context.Context) (T, error)) *tick.Task[T] {
	t := newPoolTask(ctx, f)
	if err := p.submit(ctx, t, true); err != nil {
		t.refuse(p, err)
	}
	return &t.Task
}

// TryGo is like [Pool.Go], but returns [ErrFull] instead of waiting. If it
// returns an error, the task is nil.
func (p *Pool) TryGo[T any](ctx context.Context, f func(context.Context) (T, error)) (*tick.Task[T], error) {
	t := newPoolTask(ctx, f)
	if err := p.submit(ctx, t, false); err != nil {
		return nil, core.NotStarted(p.name, err)
	}
	return &t.Task, nil
}

func (p *Pool) submit(ctx context.Context, t job, wait bool) error {
	var step func(action string, params ...any)
	if trace.On {
		step = p.stepsOf(ctx, t, wait)
	}
	if err := p.enter(ctx, step); err != nil {
		return err
	}
	defer p.leave()
	var done func()
	if trace.On {
		done = trace.Order()
	}
	select {
	case p.queue <- t: // the common case, and cheaper than the select below
		if trace.On {
			step("Send")
			done()
		}
		return nil
	default:
		if trace.On {
			step("Full")
			done()
		}
	}
	if !wait {
		return ErrFull
	}
	select {
	case p.queue <- t:
		return nil
	case <-ctx.Done():
		if trace.On {
			step("GiveUp")
		}
		return core.Canceled(ctx)
	case <-p.closing:
		if trace.On {
			step("GiveUp")
		}
		return ErrClosed
	}
}

// enter lets a caller in, who must then call leave. It returns an error if the
// task cannot start any more. step is nil in a normal build.
func (p *Pool) enter(ctx context.Context, step func(action string, params ...any)) error {
	var done func()
	if trace.On {
		done = trace.Order()
	}
	ended := ctx.Err() != nil
	if trace.On {
		step("CheckCaller", !ended)
		done()
	}
	if ended {
		return core.Canceled(ctx)
	}
	if trace.On {
		done = trace.Order()
	}
	closing := false
	select {
	case <-p.closing:
		closing = true
	default:
	}
	if trace.On {
		step("CheckClosing", !closing)
		done()
	}
	if closing || !p.gate.Enter() {
		return ErrClosed
	}
	return nil
}

// stepsOf records the steps of the caller of t for models/pool. The model has a
// set of names for each kind of task.
func (p *Pool) stepsOf(ctx context.Context, t job, wait bool) func(action string, params ...any) {
	kind := "try"
	if wait {
		kind = "go"
	}
	key := any(t)
	if ctx.Done() != nil {
		kind, key = kind+"Ctx", ctx // a test that ends ctx knows this name
	}
	name := trace.Name(kind, key)
	return func(action string, params ...any) {
		trace.Step(p, action, nil, append([]any{name}, params...)...)
	}
}

// leave closes the queue once the pool is closing and no caller can send.
func (p *Pool) leave() {
	if !p.gate.Leave() {
		return
	}
	if trace.On {
		done := trace.Order()
		defer done()
		trace.Step(p, "CloseQueue", nil)
	}
	close(p.queue)
}

// Shutdown stops the pool. It refuses new tasks with [ErrClosed], and the tasks
// in the queue still run. It returns nil when all of them have ended.
//
// If ctx ends first, Shutdown cancels the running tasks and drops the tasks in
// the queue. It still waits for the running tasks, so that no goroutine stays
// behind. It returns an error if it dropped a task, or if a task failed after the
// cancel. A task that still returns without an error was not cut. If all of them
// do, Shutdown returns nil.
//
// You can call Shutdown more than once. Each call returns an error if one of
// them cut work. A task of the pool must not call it, because it would wait for
// itself.
func (p *Pool) Shutdown(ctx context.Context) error {
	p.close()
	return p.drain.Await(ctx, fmt.Sprintf("pool %q", p.name), ErrClosed, func() {
		for i := range p.workers {
			p.workers[i].stop(ErrClosed)
		}
	})
}

func (w *poolWorker) Work(struct{}) {
	for t := range w.pool.queue {
		t.run(w.pool, w)
	}
}

func (w *poolWorker) Ended() {
	if trace.On {
		done := trace.Order()
		defer done()
		w.step("Gone")
	}
	if w.pool.live.Add(-1) == 0 {
		close(w.pool.drain.Idle)
	}
}

// poolTask is the task and all it needs to run, in one allocation.
type poolTask[T any] struct {
	tick.Task[T]

	ctx  context.Context
	hook *tick.Hook
	f    func(context.Context) (T, error)
}

func newPoolTask[T any](ctx context.Context, f func(context.Context) (T, error)) *poolTask[T] {
	return &poolTask[T]{ctx: ctx, hook: core.HookFrom(ctx), f: f}
}

func (t *poolTask[T]) run(p *Pool, w *poolWorker) {
	var done func()
	if trace.On {
		done = trace.Order()
	}
	ended := t.ctx.Err() != nil
	if trace.On {
		w.step("CheckTask", !ended)
		done()
	}
	if ended {
		t.refuse(p, core.Canceled(t.ctx))
		return
	}
	if w.mustStop("CheckDrain") {
		p.drain.NoteCut(ErrClosed)
		t.refuse(p, ErrClosed)
		return
	}
	defer t.settle(w)
	w.started.Add(1)
	var ctx context.Context
	if t.ctx.Done() == nil {
		// Only the pool can cancel this task, so it needs no context of its own.
		ctx = &valuesContext{Context: p.drain.Ctx, values: t.ctx}
	} else {
		var cancel context.CancelCauseFunc
		ctx, cancel = context.WithCancelCause(t.ctx)
		defer cancel(nil)
		w.set(cancel)
		defer w.set(nil)
		if w.mustStop("CheckAgain") { // Shutdown may have missed the new cancel
			cancel(ErrClosed)
		}
	}
	if trace.On {
		defer func() { w.step("FunctionEnds", ending(core.ErrorOf(&t.Task))) }()
	}
	core.ExecTask(ctx, t.hook, p.name, core.Single, t.f, &t.Task)
}

// ending is the word of models/pool for the end of a function with err.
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

func (t *poolTask[T]) settle(w *poolWorker) {
	defer t.release() // deferred, since Hook.Panicked may call runtime.Goexit
	err := core.ErrorOf(&t.Task)
	var done func()
	if trace.On {
		done = trace.Order()
	}
	w.pool.drain.NoteCut(err)
	if trace.On {
		w.step("Settle", err != nil)
		done()
	}
	// Count before release, which wakes the callers that wait for the task.
	if err != nil {
		w.failed.Add(1)
		core.ReportAll(t.ctx, t.hook, err)
	} else {
		w.completed.Add(1)
	}
}

func (t *poolTask[T]) refuse(p *Pool, reason error) {
	core.Fail(&t.Task, core.NotStarted(p.name, reason))
	t.release()
}

// release finishes the task. The caller may keep it, so it must not keep what f
// and ctx hold.
func (t *poolTask[T]) release() {
	t.f, t.ctx = nil, nil
	core.Finish(&t.Task)
}

// valuesContext is canceled like Context, and has the values of values.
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
