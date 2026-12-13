// Package pool is a worker pool for tasks that continue after their caller returns. It
// has a limited number of goroutines and a queue with a limit.
//
// Use it for work that the caller should not wait for, such as a callback after an
// HTTP request. It limits the goroutines, reports each panic, and finishes the accepted
// work before the program stops.
//
//   - Use [Pool.Go] if the caller can wait for a place in the queue.
//   - Use [Pool.TryGo] if the caller must get an answer at once.
//   - Use [Pool.GoKey] if tasks that belong together must run in order, and
//     [Pool.TryGoKey] if the caller must also get an answer at once.
//   - Use [Pool.Shutdown] when the program stops.
//   - Use [Pool.Stats] to see if the pool has too much work.
package pool

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

var (
	// ErrFull is in the error of [Pool.TryGo] and [Pool.TryGoKey] when the queue has no
	// room. The error also matches [tick.ErrNotStarted].
	ErrFull = errors.New("tick: pool is full")
	// ErrClosed is in the error of a task that came after [Pool.Shutdown]. It
	// is also the cancel cause of a task that Shutdown had to cancel.
	ErrClosed = errors.New("tick: pool is closed")
)

// Policy says how many tasks a [Pool] runs, and how many can wait.
type Policy struct {
	// Workers is the largest number of tasks that run at the same time. It must be
	// at least 1.
	Workers int
	// Queue is the number of tasks that can wait. With 0, [Pool.Go] waits for a
	// free worker, and [Pool.TryGo] fails unless a worker is free at that moment. A
	// worker needs a moment to become free after each task. So leave some room in
	// the queue if you use TryGo.
	//
	// A task of [Pool.GoKey] that waits for its key is in the queue too, also while
	// a worker is free. The queue needs memory only for the tasks that wait, so a
	// large number costs nothing by itself.
	Queue int
}

// Pool runs tasks on a limited number of goroutines, with a queue that has a
// limit. Use it for work that continues after its caller returns. Use
// [tick.Run] for everything else. Its methods are safe for concurrent use.
//
// A worker has a goroutine only while there is work for it, and for one or two seconds
// after that. The owner must call [Pool.Shutdown] when the program stops. If not, the
// tasks that remain are lost.
type Pool struct {
	name    string
	drain   *core.Drain
	workers []poolWorker

	_ [64]byte // the fields above never change, so they do not share a cache line with the lock

	tasks   scheduler
	watched bool // a Shutdown has canceled the tasks, and looks for stuck ones; under the lock
}

// poolWorker has the context of its current task, so that Shutdown can cancel it.
// It also has the counts of its tasks, which only the worker itself writes.
type poolWorker struct {
	pool    *Pool
	task    job                         // nil if it has none; under the lock of the scheduler
	current atomic.Pointer[taskContext] // nil if the context of the task cannot end

	started, completed, failed atomic.Int64

	_ [72]byte // to 128 bytes, so that no two workers write to one cache line
}

func (w *poolWorker) register(ctx *taskContext) {
	done := trace.Order()
	w.step("Register")
	w.current.Store(ctx)
	done()
}

// unregister ends the context of the task, as the last step.
func (w *poolWorker) unregister(ctx *taskContext) {
	done := trace.Order()
	w.step("Unregister")
	w.current.Store(nil)
	done()
	ctx.end()
}

func (w *poolWorker) stop(cause error) {
	done := trace.Order()
	w.step("Stop") // before the task can see the cancel
	ctx := w.current.Load()
	done()
	if ctx != nil {
		ctx.cancel(cause)
	}
}

// New starts a pool. The name is the name of all its tasks, in panics and
// for the [tick.Hook]. New panics if policy.Workers is below 1 or policy.Queue below 0.
func New(name string, policy Policy) *Pool {
	workers, queue := policy.Workers, policy.Queue
	if workers < 1 {
		panic(fmt.Sprintf("tick: pool.Policy.Workers must be at least 1, got %d", workers))
	}
	if queue < 0 {
		panic(fmt.Sprintf("tick: pool.Policy.Queue must be at least 0, got %d", queue))
	}
	p := &Pool{
		name:    name,
		workers: make([]poolWorker, workers),
		drain:   core.NewDrain(ErrClosed, 1), // the pool itself, until Shutdown
	}
	p.tasks.open(p.workers, queue, p.drain)
	for i := range p.workers {
		p.workers[i].pool = p
	}
	return p
}

// Stats is a count of the tasks of a [Pool], from [Pool.Stats].
type Stats struct {
	// Running is the number of tasks that run now.
	Running int
	// Queued is the number of tasks in the queue, also of those that wait for their key.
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
	p.tasks.mu.Lock()
	defer p.tasks.mu.Unlock()
	s.Queued = p.tasks.waiting()
	return s
}

// Go adds f to the queue, and waits while the queue is full. Callers that wait are
// served in order.
//
// ctx covers the whole life of the task. If it ends while the task waits, f
// never runs. If it ends later, the context of f is canceled. Some work must
// continue after its caller, for example after the answer to a request. For
// such work, pass [context.WithoutCancel].
//
// You can ignore the returned task. A panic is always reported, through
// [tick.Hook] or the log. If nobody reads an ordinary error, tick reports it too, but
// late; see Lost of the hook. So handle an error that matters in f.
func (p *Pool) Go[T any](ctx context.Context, f func(context.Context) (T, error)) *tick.Task[T] {
	t := newPoolTask(ctx, f)
	if err := p.submit(ctx, t, true); err != nil {
		t.refuse(p, err)
		t.forget()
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

// GoKey is like [Pool.Go], but tasks with the same key run one after another. Use it
// if the order matters for one customer, order or file, and not between two of them.
//
// The tasks of a key run in the order in which their calls got a place in the queue.
// Calls from one goroutine are always in order. The next task starts when the one
// before it has ended, whatever its result is: an error, a panic, [runtime.Goexit] or
// a cancel stops only that task. Tasks of other keys, and tasks without a key, run at
// the same time.
//
// A task that waits for its key takes a place in the queue, but no worker. If callers
// wait in GoKey for a place, one whose key is busy lets the others go first when a
// worker is free for them.
//
// Two keys are equal if == says so and they have the same type. A key of an interface
// type counts as the value in it. GoKey panics if == panics for the key, such as for
// an interface with a slice in it. A key that is not equal to itself, such as NaN, is
// equal to no other key, so its task runs without an order. The pool forgets a key
// after its last task, so the number of keys has no limit.
//
// A task must not wait for the result of a later task of its own key, because that one
// waits for the first to end. With [tick.Task.WaitContext], the wait ends with its
// context.
func (p *Pool) GoKey[K comparable, T any](ctx context.Context, key K, f func(context.Context) (T, error)) *tick.Task[T] {
	if !equal(key, key) {
		return p.Go(ctx, f)
	}
	t := newKeyedTask(ctx, key, f)
	if err := p.submit(ctx, &t.keyed, true); err != nil {
		t.refuse(p, err)
		t.forget()
	}
	return &t.Task
}

// TryGoKey is like [Pool.GoKey], but returns [ErrFull] instead of waiting for a place.
// If it returns an error, the task is nil. If the pool has no queue, TryGoKey also
// fails while an earlier task of the key has not ended.
func (p *Pool) TryGoKey[K comparable, T any](
	ctx context.Context, key K, f func(context.Context) (T, error),
) (*tick.Task[T], error) {
	if !equal(key, key) {
		return p.TryGo(ctx, f)
	}
	t := newKeyedTask(ctx, key, f)
	if err := p.submit(ctx, &t.keyed, false); err != nil {
		return nil, core.NotStarted(p.name, err)
	}
	return &t.Task, nil
}

// equal panics if a key has a value that cannot be compared. Such a value has no hash
// either, so this keeps the panic out of the lock of the scheduler.
func equal[K comparable](a, b K) bool { return a == b }

func (p *Pool) submit(ctx context.Context, t job, wait bool) error {
	if !look(&p.tasks, trace.Order(), t, ctx.Err() == nil) {
		return core.Canceled(ctx)
	}
	return p.tasks.submit(ctx, t, wait)
}

// Shutdown stops the pool. It refuses new tasks with [ErrClosed], and the tasks
// in the queue still run. It returns nil when all of them have ended.
//
// If ctx ends first, Shutdown cancels the running tasks and drops the tasks in
// the queue. It still waits for the running tasks, so that no goroutine stays
// behind. It returns an error if it dropped a task, or if a task failed after the
// cancel. A task that still returns without an error was not cut. If all of them
// do, Shutdown returns nil. If a task ignores the cancel, Stuck of its [tick.Hook]
// gets the name of the pool.
//
// You can call Shutdown more than once. Each call returns an error if one of
// them cut work. A task of the pool must not call it, because it would wait for
// itself.
func (p *Pool) Shutdown(ctx context.Context) error {
	p.tasks.close()
	var watches []*core.Watch
	err := p.drain.Await(ctx, fmt.Sprintf("pool %q", p.name), func() {
		for i := range p.workers {
			p.workers[i].stop(ErrClosed)
		}
		watches = p.watch()
	})
	for _, w := range watches {
		w.Stop()
	}
	return err
}

// watch looks for stuck tasks after a cancel. Each task has its own hook, so each one has
// its own watch. If another Shutdown does that already, watch returns none.
func (p *Pool) watch() []*core.Watch {
	p.tasks.mu.Lock()
	defer p.tasks.mu.Unlock()
	if p.watched {
		return nil
	}
	p.watched = true
	var watches []*core.Watch
	for i := range p.workers {
		w := &p.workers[i]
		t := w.task
		if t == nil {
			continue
		}
		ctx, hook := t.owner()
		watches = append(watches, core.WatchStuck(&valuesContext{Context: p.drain.Ctx, values: ctx}, hook, func() []string {
			p.tasks.mu.Lock()
			defer p.tasks.mu.Unlock()
			if w.task != t {
				return nil
			}
			return []string{p.name}
		}))
	}
	return watches
}

func (w *poolWorker) Work(struct{}) {
	for t := w.pool.tasks.next(w); t != nil; t = w.pool.tasks.next(w) {
		t.run(w.pool, w)
	}
}

func (w *poolWorker) Ended() {
	w.stepGone() // before Shutdown can see it. Another goroutine can already run for w
	w.pool.drain.Leave()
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

// keyedTask is a poolTask with a key.
type keyedTask[T any] struct {
	poolTask[T]

	keyed keyed
}

func newKeyedTask[T any](ctx context.Context, key any, f func(context.Context) (T, error)) *keyedTask[T] {
	t := &keyedTask[T]{poolTask[T]{ctx: ctx, hook: core.HookFrom(ctx), f: f}, keyed{key: key}}
	t.keyed.task = &t.poolTask
	return t
}

func (t *poolTask[T]) run(p *Pool, w *poolWorker) {
	if !w.look(trace.Order(), "CheckTask", t.ctx.Err() == nil) {
		t.refuse(p, core.Canceled(t.ctx))
		return
	}
	if !w.look(trace.Order(), "CheckDrain", p.drain.Start()) {
		t.refuse(p, ErrClosed)
		return
	}
	defer t.settle(w)
	w.started.Add(1)
	ctx := p.drain.Ctx
	switch {
	case t.ctx == context.Background(): // it has no values, so this needs no new context
	case t.ctx.Done() == nil:
		// Only the pool can cancel this task, so it needs no context of its own.
		ctx = &valuesContext{Context: ctx, values: t.ctx}
	default:
		own := &taskContext{Context: t.ctx}
		w.register(own)
		defer w.unregister(own)
		if !w.look(trace.Order(), "CheckAgain", p.drain.Ctx.Err() == nil) { // Shutdown may have missed the new context
			own.cancel(ErrClosed)
		}
		ctx = own
	}
	if trace.On { // a deferred call that does nothing would still cost time
		defer func() { w.functionEnds(core.ErrorOf(&t.Task)) }()
	}
	core.ExecTask(ctx, t.hook, p.name, core.Single, t.f, &t.Task)
}

func (t *poolTask[T]) settle(w *poolWorker) {
	defer t.release() // deferred, since Hook.Panicked may call runtime.Goexit
	err := core.ErrorOf(&t.Task)
	done := trace.Order()
	w.pool.drain.End(err)
	w.look(done, "Settle", err != nil)
	// Count before release, which wakes the callers that wait for the task.
	if err != nil {
		w.failed.Add(1)
		core.ReportAll(t.ctx, t.hook, err)
		t.watchError(w.pool, err)
	} else {
		w.completed.Add(1)
	}
}

func (t *poolTask[T]) refuse(p *Pool, reason error) {
	err := core.NotStarted(p.name, reason)
	core.Fail(&t.Task, err)
	t.watchError(p, err)
	t.release()
}

// watchError makes sure that err does not get lost. Nobody can miss a panic, which is
// reported already, or the end of the context that the caller gave.
func (t *poolTask[T]) watchError(p *Pool, err error) {
	if _, panicked := core.AsPanic(err); panicked || core.MeaningOf(t.ctx, err) == core.Echo {
		return
	}
	core.WatchError(t.ctx, t.hook, p.name, &t.Task)
}

// release finishes the task. The caller may keep it, so it must not keep what f
// holds. For the context, see forget.
func (t *poolTask[T]) release() {
	t.f = nil
	core.Finish(&t.Task)
}

func (t *poolTask[T]) owner() (context.Context, *core.Hook) { return t.ctx, t.hook }

func (t *poolTask[T]) forget() { t.ctx = nil }
