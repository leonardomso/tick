package tick

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/leonardomso/tick/internal/core"
)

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
	gate    core.Gate // closes tasks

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
// The first failure, of a task or of f, cancels the context of the group. Run
// returns that failure, even if f handled it. If f returns an error that wraps
// the first failure, Run returns the error of f. Run also adds any later panic
// and the errors of cleanups.
//
// If ctx ends and cuts work, the error matches ctx.Err() and [context.Cause].
// Work that finished in spite of it is not an error.
//
// If f panics, Run waits for the tasks and returns a [PanicError]. If f or a
// cleanup calls [runtime.Goexit], Run cannot return. If a task has panicked
// too, Run then raises that panic again, so that it is not lost.
//
// Run panics if limit is below 1.
func Run[R any](ctx context.Context, limit Limit, f func(*Group) (R, error)) (R, error) {
	return run(ctx, limit, false, "Run", f)
}

// RunAll is like [Run], but a failure does not cancel the other tasks. It
// returns every error, combined with [errors.Join]. A panic is a bug and not an
// expected failure, so it still cancels the group at once.
func RunAll[R any](ctx context.Context, limit Limit, f func(*Group) (R, error)) (R, error) {
	return run(ctx, limit, true, "RunAll", f)
}

func run[R any](ctx context.Context, limit Limit, collect bool, name string, f func(*Group) (R, error)) (result R, err error) {
	core.CheckLimit(int(limit))
	g := newGroup(ctx, int64(limit), collect)
	returned := false
	defer func() {
		goexit := false
		if !returned {
			v := recover()
			goexit = v == nil
			err = core.Unreturned(name, v)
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
			for p := range core.NewPanics(ctx, err) {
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
		hook:    core.HookFrom(ctx),
		limit:   limit,
		collect: collect,
		tasks:   make(chan runner),
	}
	g.ctx, g.cancel = context.WithCancelCause(ctx)
	g.gate.Open()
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

// Go starts f as a task and returns at once. It blocks while the group is at
// its limit. If the context of the group ends first, f never runs. The returned
// task then already has its error, which matches [ErrNotStarted].
//
// The name appears in panics and in the [Hook].
//
// A task may call Go on its own group, but read about limits in the package
// documentation first. Go panics after Run has waited for the tasks. So it also
// panics in a cleanup.
func (g *Group) Go[T any](name string, f func(context.Context) (T, error)) *Task[T] {
	return start(g, name, core.Single, f)
}

func start[T any](g *Group, name string, index int, f func(context.Context) (T, error)) *Task[T] {
	t := &groupTask[T]{name: name, index: index, f: f}
	g.add(name, t)
	return &t.Task
}

// spawn starts code of tick itself, which runs the functions of the caller
// through core.Exec. The hook does not see it. f stores its error in *err,
// because a function of the caller can end the goroutine before f returns.
func (g *Group) spawn(name string, f func(ctx context.Context, err *error)) {
	g.add(name, &helperTask{name: name, f: f})
}

func (g *Group) add(name string, t runner) {
	if !g.gate.Enter() {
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
	go core.Keep((*groupWorker)(g), t)
}

// groupWorker is a goroutine of a Group.
type groupWorker Group

// Work runs tasks until the group closes the channel. Once f has returned, few
// new tasks are to be expected, so a worker then ends instead of waiting for
// the close. That saves a park and a wake for each worker.
func (w *groupWorker) Work(first runner) {
	g := (*Group)(w)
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

// Ended lets Run return.
func (w *groupWorker) Ended() { w.workers.Done() }

// leave closes the group once f and all tasks are done. Nobody can send on
// tasks at that point, because every sender has entered the gate.
func (g *Group) leave() {
	if g.gate.Leave() {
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
	core.ExecTask(g.ctx, g.hook, t.name, t.index, t.f, &t.Task)
}

func (t *groupTask[T]) settle(g *Group) {
	t.f = nil // the caller may keep the task; do not keep what f captured
	if err := core.ErrorOf(&t.Task); err != nil {
		g.fail(err) // before finish, so that a waiter sees the canceled group
	}
	core.Finish(&t.Task)
}

func (t *groupTask[T]) refuse(g *Group) {
	core.Fail(&t.Task, core.NotStarted(core.Label(t.name, t.index), core.Canceled(g.ctx)))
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

func (t *helperTask) refuse(g *Group) { g.fail(core.NotStarted(t.name, core.Canceled(g.ctx))) }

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
	for p := range core.NewPanics(g.ctx, err) {
		if !slices.ContainsFunc(g.errs, func(e error) bool { return errors.Is(e, p) }) {
			fresh = true
			break
		}
	}
	switch _, old := core.AsPanic(err); {
	case !fresh && old:
		return // the cause of the cancel, or a panic that another task returned too
	case !fresh && core.Echoes(g.ctx, err):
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
		g.cut = core.Canceled(g.ctx)
	}
}

// failBody records the error that the function passed to Run returned. It often
// wraps the error of a task, which is already recorded. It then replaces that
// one, to keep what f added to it.
func (g *Group) failBody(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.noteParent()
	if core.Echoes(g.ctx, err) && g.cut != nil {
		g.cut = core.CanceledAs(g.ctx, err)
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

// Cleanup registers f to run after all tasks have ended, also after a failure
// or a panic. Cleanups run one at a time, the last one first. An error or a
// panic in one does not stop the others.
//
// The context of f has the values of the context of the group, but it never
// ends. Cleanup panics if Run has already returned.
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
	core.Exec(context.WithoutCancel(g.ctx), nil, c.name, core.Single, func(ctx context.Context) (struct{}, error) {
		return none, c.f(ctx)
	}, &none, &err)
}
