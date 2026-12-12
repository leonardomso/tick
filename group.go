package tick

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
)

// Limit is the largest number of tasks that run at the same time. It must be at
// least 1.
type Limit int

func (l Limit) check() {
	if l < 1 {
		panic(fmt.Sprintf("tick: limit must be at least 1, got %d", int(l)))
	}
}

// Group starts tasks. [Run] and [RunAll] create it; the zero value is not
// usable. Its methods are safe for concurrent use.
type Group struct {
	ctx     context.Context
	cancel  context.CancelCauseFunc
	hook    *Hook
	limit   int64
	collect bool // RunAll

	// Workers are started on demand, up to limit, and then reused: a goroutine
	// whose stack has already grown is cheaper than a new one. An unbuffered
	// channel makes Go block while every worker is busy.
	tasks   chan runner
	started atomic.Int64 // workers that hold a slot
	blocked atomic.Int64 // calls of Go that wait for a slot
	ending  atomic.Bool  // f has returned
	workers sync.WaitGroup
	gate    gate // closes tasks

	mu       sync.Mutex
	errs     []error // failures, the first one first
	failed   bool    // a failure canceled the context
	cut      error   // the parent context ended and cut work short
	cleanups []cleanup
	sealed   bool // no more cleanups
}

// runner is a groupTask of any result type, or a helperTask.
type runner interface {
	run(*Group)
	refuse(*Group) // instead of run, if the context ended first
}

type cleanup struct {
	name string
	f    func(context.Context) error
}

// Run calls f with a new group, waits for every task of the group, and returns
// the result of f.
//
// The first failure, of a task or of f, cancels the context of the group and is
// the error that Run returns, even if f handled it. If f returns an error that
// wraps the first failure, Run returns that one. Run also returns any later
// panic, joined to the first failure, and the errors of cleanups.
//
// If ctx ends and cuts work short, the error matches ctx.Err() and
// [context.Cause]. Work that finished in spite of it is not an error.
//
// A panic in f becomes a [PanicError], after the tasks have ended. If f or a
// cleanup calls [runtime.Goexit], Run cannot return, so it panics with a panic
// of a task rather than lose it. Run also panics if limit is below 1.
func Run[R any](ctx context.Context, limit Limit, f func(*Group) (R, error)) (R, error) {
	return run(ctx, limit, false, "Run", f)
}

// RunAll is like [Run], but a failure does not cancel the other tasks. Every
// error is returned, combined with [errors.Join]. A panic is a bug and not an
// expected failure, so it still cancels the group at once.
func RunAll[R any](ctx context.Context, limit Limit, f func(*Group) (R, error)) (R, error) {
	return run(ctx, limit, true, "RunAll", f)
}

func run[R any](ctx context.Context, limit Limit, collect bool, name string, f func(*Group) (R, error)) (result R, err error) {
	limit.check()
	g := newGroup(ctx, int64(limit), collect)
	returned := false
	defer func() {
		goexit := false
		if !returned {
			v := recover()
			goexit = v == nil
			err = unreturned(name, v)
		}
		finished := false
		defer func() {
			if !goexit && finished {
				return
			}
			// f or a cleanup called runtime.Goexit, so the error will not reach
			// the caller. A panic must not be lost with it.
			// One that only canceled ctx is returned elsewhere.
			err := g.result()
			for p := range newPanics(ctx, err) {
				panic(fmt.Sprintf("%v\n\n%s", err, p.Stack))
			}
		}()
		err = g.finish(err)
		finished = true
	}()
	result, err = f(g)
	returned = true
	return result, err
}

func newGroup(ctx context.Context, limit int64, collect bool) *Group {
	g := &Group{
		hook:    hookFrom(ctx),
		limit:   limit,
		collect: collect,
		tasks:   make(chan runner),
	}
	g.ctx, g.cancel = context.WithCancelCause(ctx)
	g.gate.open()
	g.workers.Add(1) // left when tasks is closed, so that Wait cannot race with Add
	return g
}

// finish waits for the tasks, runs the cleanups and returns the final error.
func (g *Group) finish(err error) error {
	if err != nil {
		g.failBody(err)
	}
	g.ending.Store(true)
	g.leave()
	g.workers.Wait()
	defer g.cancel(nil) // deferred, since a cleanup may call runtime.Goexit
	g.runCleanups()
	return g.result()
}

func (g *Group) result() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	errs := g.errs
	if g.cut != nil {
		errs = append([]error{g.cut}, errs...)
	}
	if len(errs) == 1 {
		return errs[0]
	}
	return errors.Join(errs...)
}

// Go starts f as a task and returns at once, or blocks while the group is at
// its limit. If the context of the group ends first, f never runs and the
// returned task already holds the error, which matches [ErrNotStarted].
//
// The name appears in panics and is passed to the [Hook]. Go may be called from
// a task, but see the note on nested work in the package documentation. Go
// panics once Run has waited for the tasks, so also in a cleanup.
func (g *Group) Go[T any](name string, f func(context.Context) (T, error)) *Task[T] {
	return start(g, name, single, f)
}

func start[T any](g *Group, name string, index int, f func(context.Context) (T, error)) *Task[T] {
	t := &groupTask[T]{name: name, index: index, f: f}
	g.add(name, t)
	return &t.Task
}

// spawn starts code of tick itself, which runs the functions of the caller
// through exec. The hook does not see it. f stores its error in *err, because a
// function of the caller can end the goroutine before f returns.
func (g *Group) spawn(name string, f func(ctx context.Context, err *error)) {
	g.add(name, &helperTask{name: name, f: f})
}

func (g *Group) add(name string, t runner) {
	if !g.gate.enter() {
		panic(fmt.Sprintf("tick: task %q started after Run had waited for the tasks", name))
	}
	if !g.submit(t) {
		t.refuse(g)
		g.leave()
	}
}

// submit hands t to a worker. It reports false if the context ended first.
func (g *Group) submit(t runner) bool {
	if g.ctx.Err() != nil {
		return false
	}
	select {
	case g.tasks <- t: // an idle worker
		return true
	default:
	}
	if g.takeSlot() {
		g.startWorker(t)
		return true
	}
	// A worker that ends gives up its slot and then looks at blocked; this does
	// the same in the other order. One of the two always sees the other.
	g.blocked.Add(1)
	defer g.blocked.Add(-1)
	if g.takeSlot() {
		g.startWorker(t)
		return true
	}
	select {
	case g.tasks <- t:
		return true
	case <-g.ctx.Done():
		return false
	}
}

func (g *Group) takeSlot() bool {
	for n := g.started.Load(); n < g.limit; n = g.started.Load() {
		if g.started.CompareAndSwap(n, n+1) {
			return true
		}
	}
	return false
}

func (g *Group) startWorker(t runner) {
	g.workers.Add(1)
	go keep(g, t)
}

// work runs tasks until the group closes the channel. Once f has returned, few
// new tasks are to be expected, so a worker then ends instead of waiting for
// the close. That saves a park and a wake for each worker.
func (g *Group) work(first runner) {
	for t, ok := first, true; ok; t, ok = <-g.tasks {
		if t != nil {
			t.run(g)
		}
		if g.ending.Load() {
			g.started.Add(-1)
			if g.blocked.Load() == 0 || !g.takeSlot() {
				return
			}
		}
	}
}

func (g *Group) ended() { g.workers.Done() }

// leave closes the group once f and all tasks are done. Nobody can send on
// tasks at that point, because every sender has entered the gate.
func (g *Group) leave() {
	if g.gate.leave() {
		close(g.tasks)
		g.workers.Done()
	}
}

// groupTask is the task and all it needs to run, in one allocation.
type groupTask[T any] struct {
	Task[T]
	name  string
	index int
	f     func(context.Context) (T, error)
}

func (t *groupTask[T]) run(g *Group) {
	defer g.leave()
	// The context can end while the task is handed over. It must not start then.
	if g.ctx.Err() != nil {
		t.refuse(g)
		return
	}
	defer t.settle(g)
	exec(g.ctx, g.hook, t.name, t.index, t.f, &t.val, &t.err)
}

func (t *groupTask[T]) settle(g *Group) {
	t.f = nil // the caller may keep the task; do not keep what f captured
	if t.err != nil {
		g.fail(t.err) // before finish, so that a waiter sees the canceled group
	}
	t.finish()
}

func (t *groupTask[T]) refuse(g *Group) {
	t.err = notStarted(label(t.name, t.index), canceled(g.ctx))
	t.settle(g)
}

// helperTask runs code of tick; see spawn.
type helperTask struct {
	name string
	f    func(ctx context.Context, err *error)
}

func (t *helperTask) run(g *Group) {
	defer g.leave()
	if g.ctx.Err() != nil {
		t.refuse(g)
		return
	}
	var err error
	defer func() {
		if err != nil {
			g.fail(err)
		}
	}()
	t.f(g.ctx, &err)
}

func (t *helperTask) refuse(g *Group) { g.fail(notStarted(t.name, canceled(g.ctx))) }

// fail records the error of a task, and cancels the group if needed.
func (g *Group) fail(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.record(err)
}

// hasFailed reports whether the group has recorded a failure.
func (g *Group) hasFailed() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.errs) > 0
}

func (g *Group) record(err error) {
	g.noteParent()
	fresh := false // err holds a panic that is not recorded yet
	for p := range newPanics(g.ctx, err) {
		if !slices.ContainsFunc(g.errs, func(e error) bool { return errors.Is(e, p) }) {
			fresh = true
			break
		}
	}
	switch _, old := asPanic(err); {
	case !fresh && old:
		return // the cause of the cancel, or a panic that another task returned too
	case !fresh && echoes(g.ctx, err):
		return // it only says that the context ended
	case g.collect || fresh || len(g.errs) == 0:
		g.errs = append(g.errs, err)
	}
	if !g.collect || fresh {
		g.failed = g.failed || g.ctx.Err() == nil
		g.cancel(err)
	}
}

// noteParent records that the context ended, unless a failure did it.
func (g *Group) noteParent() {
	if g.cut == nil && !g.failed && g.ctx.Err() != nil {
		g.cut = canceled(g.ctx)
	}
}

// failBody records the error that the function passed to Run returned. It often
// wraps the error of a task, which is already recorded. It then replaces that
// one, to keep what f added to it.
func (g *Group) failBody(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.noteParent()
	if echoes(g.ctx, err) && g.cut != nil {
		g.cut = canceledAs(g.ctx, err)
		return
	}
	if !errors.Is(err, ErrNotStarted) { // that one wraps the failure as its cause only
		rest := slices.DeleteFunc(slices.Clone(g.errs), func(e error) bool { return errors.Is(err, e) })
		if len(rest) < len(g.errs) {
			g.errs = append(rest, err)
			return
		}
	}
	g.record(err)
}

// Cleanup registers f to run after all tasks have ended, even after a failure
// or a panic. Cleanups run one at a time, the last one first, and an error or a
// panic in one does not stop the others. The context passed to f has the values
// of the group's context, but is not canceled. Cleanup panics if Run has
// already returned.
func (g *Group) Cleanup(name string, f func(context.Context) error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.sealed {
		panic(fmt.Sprintf("tick: Cleanup(%q) called after Run returned", name))
	}
	g.cleanups = append(g.cleanups, cleanup{name, f})
}

func (g *Group) runCleanups() {
	g.mu.Lock()
	n := len(g.cleanups)
	if n == 0 {
		g.sealed = true
		g.mu.Unlock()
		return
	}
	c := g.cleanups[n-1]
	g.cleanups = g.cleanups[:n-1]
	g.mu.Unlock()

	// Deferred, so that a cleanup that calls runtime.Goexit does not stop the
	// ones after it.
	defer g.runCleanups()
	var err error
	defer func() {
		if err != nil {
			g.mu.Lock()
			g.errs = append(g.errs, err)
			g.mu.Unlock()
		}
	}()
	var none struct{}
	exec(context.WithoutCancel(g.ctx), nil, c.name, single, func(ctx context.Context) (struct{}, error) {
		return none, c.f(ctx)
	}, &none, &err)
}
