// Package group runs tasks that end together. It is the engine of tick.Run, and of
// all the parts that run on a group.
package group

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"github.com/leonardomso/tick/internal/core"
)

// Group starts tasks. [Run], [RunAll] and [New] create it.
type Group struct {
	hook      *core.Hook
	scheduler scheduler   // who may run
	outcome   outcome     // what the failures mean
	names     Names       // of what can be stuck
	watch     *core.Watch // nil until the owner waits for canceled tasks
	scope     bool        // of a Scope: anybody can start a task at any time, also too late

	mu       sync.Mutex
	cleanups []cleanup
	sealed   bool // no more cleanups
}

// Names knows which functions of the caller run. [scheduler] is one.
type Names interface {
	// Running returns the name of each function of the caller that runs now.
	Running() []string
}

// runner is a groupTask of any result type, or a helperTask.
type runner interface {
	place() *link
	label() string
	run(g *Group)
	refuse(g *Group) // instead of run, if the context ended first
	over() bool      // it has ended, and only its worker does not know it yet
}

type cleanup struct {
	name string
	f    func(context.Context) error
}

// Run is tick.Run.
func Run[R any](ctx context.Context, limit int, f func(context.Context, *Group) (R, error)) (R, error) {
	return run(ctx, limit, firstFailure, "Run", f)
}

// RunAll is tick.RunAll.
func RunAll[R any](ctx context.Context, limit int, f func(context.Context, *Group) (R, error)) (R, error) {
	return run(ctx, limit, allFailures, "RunAll", f)
}

// RunJoin is tick.RunJoin.
func RunJoin[R any](ctx context.Context, limit int, f func(context.Context, *Group) (R, error)) (R, error) {
	return run(ctx, limit, joinFailures, "RunJoin", f)
}

func run[R any](ctx context.Context, limit int, mode mode, name string, f func(context.Context, *Group) (R, error)) (result R, err error) {
	core.CheckLimit(limit)
	g := newGroup(ctx, limit, mode)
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
			all := g.outcome.result()
			for p := range core.NewPanics(ctx, all) {
				panic(fmt.Sprintf("%v\n\n%s", all, p.Stack))
			}
		}()
		err = g.Finish(err)
		finished = true
	}()
	result, err = f(g.Context(), g)
	core.TryMethods(err) // a panic in them is one of f
	returned = true
	return result, err
}

// New returns a group whose owner calls [Group.Leave] or [Group.Finish] itself. It
// is for code that cannot use Run. collect is the behavior of RunAll.
func New(ctx context.Context, limit int, collect bool) *Group {
	if collect {
		return newGroup(ctx, limit, allFailures)
	}
	return newGroup(ctx, limit, firstFailure)
}

func newGroup(ctx context.Context, limit int, mode mode) *Group {
	g := &Group{hook: core.HookFrom(ctx)}
	g.outcome.open(ctx, mode)
	g.names = &g.scheduler
	g.scheduler.open(limit, func() { g.work(taken{}) }, g.outcome.cancel)
	return g
}

// Context is the context of the tasks.
func (g *Group) Context() context.Context { return g.outcome.ctx }

// Hook is the hook of the group, or nil.
func (g *Group) Hook() *core.Hook { return g.hook }

// Cancel cancels the tasks with a cause.
func (g *Group) Cancel(cause error) { g.outcome.cancel(cause) }

// Enter makes the group wait for one more user, until that user calls
// [Group.Leave]. The caller must be a user of the group itself.
func (g *Group) Enter() { g.scheduler.enter(nil) }

// Finish waits for the tasks, runs the cleanups and returns the final error.
func (g *Group) Finish(err error) error {
	g.endBody(err)
	g.scheduler.end()
	g.await()
	g.complete()
	return g.outcome.result()
}

// await waits for the tasks. The context ends for one of two reasons: a cancel, or the
// end of the last task. After a cancel, complete still waits for the workers.
func (g *Group) await() {
	if g.scheduler.isOpen() {
		<-g.outcome.ctx.Done()
		if g.scheduler.isOpen() {
			g.WatchStuck()
		}
	}
}

// complete waits for the workers, runs the cleanups and releases the context. It does not
// return if a cleanup calls runtime.Goexit.
func (g *Group) complete() {
	g.scheduler.workers.Wait()
	g.watch.Stop()
	g.scheduler.stepReturn()
	defer g.release(nil)
	g.runCleanups()
}

// SetNames says who knows the running functions, if the tasks are code of tick that runs
// several of them. Call it before the first task.
func (g *Group) SetNames(names Names) { g.names = names }

// WatchStuck says that the owner waits for tasks although the context has ended. Finish
// calls it too. Only the goroutine that calls Finish may use it.
func (g *Group) WatchStuck() {
	if g.watch == nil && len(g.names.Running()) > 0 { // often they have just ended
		g.watch = core.WatchStuck(g.outcome.ctx, g.hook, g.names.Running)
	}
}

// Go is the method Go of tick.Group.
func (g *Group) Go[T any](name string, f func(context.Context) (T, error)) *core.Task[T] {
	t := &groupTask[T]{name: name, f: f}
	g.add(name, t)
	return &t.Task
}

// Spawn starts code of tick itself, which runs the functions of the caller
// through core.Exec. The hook does not see it. f stores its error in *err,
// because a function of the caller can end the goroutine before f returns.
func (g *Group) Spawn(name string, f func(ctx context.Context, err *error)) {
	g.add(name, &helperTask{name: name, f: f})
}

// SpawnExtra is like [Group.Spawn], but the end of the context before f starts cuts
// no work. It is for code that only helps code that already runs, and for a loop.
func (g *Group) SpawnExtra(name string, f func(ctx context.Context, err *error)) {
	g.add(name, &extraTask{helperTask{name: name, f: f}})
}

func (g *Group) add(name string, t runner) {
	how := refused
	if !g.ended("Look", t) {
		how = g.scheduler.submit(g.outcome.ctx, t)
	} else if !g.scheduler.enter(t) {
		how = tooLate
	}
	switch how {
	case accepted:
	case refused:
		t.refuse(g)
		g.scheduler.leave(t)
	case tooLate:
		if g.scope {
			if t, ok := t.(interface{ tooLate(g *Group) }); ok {
				t.tooLate(g)
			}
			return // without it, t is a loop, whose normal end is that of its scope
		}
		panic(fmt.Sprintf("tick: task %q started after its group had waited for the tasks", name))
	}
}

// work is the code of a worker. last is zero, or the task of another worker, which
// called runtime.Goexit. This worker then takes over.
func (g *Group) work(last taken) {
	if last.task != nil {
		stepOutside("Respawn")
	}
	returned := false
	defer func() {
		if returned {
			stepOutside("Ended")
			g.scheduler.workers.Done()
		} else {
			go g.work(last)
		}
	}()
	for last = g.scheduler.next(last); last.task != nil; last = g.scheduler.next(last) {
		last.task.run(g)
	}
	returned = true
}

// Leave ends what [Group.Enter] began.
func (g *Group) Leave() { g.scheduler.leave(nil) }

// groupTask is the task and all it needs to run, in one allocation.
type groupTask[T any] struct {
	core.Task[T]
	link

	name string
	f    func(context.Context) (T, error)
}

func (t *groupTask[T]) label() string { return t.name }

func (t *groupTask[T]) run(g *Group) {
	// The context can end while the task is handed over. It must not start then.
	if g.ended("Start", t) {
		t.refuse(g)
		return
	}
	defer t.settle(g)
	core.ExecTask(g.outcome.ctx, g.hook, t.name, core.Single, t.f, &t.Task)
}

func (t *groupTask[T]) settle(g *Group) {
	t.f = nil // the caller may keep the task; do not keep what f captured
	err := core.ErrorOf(&t.Task)
	if err != nil && g.scope {
		panics := g.newPanics(err)
		lost := g.settle(t, err)
		if len(panics)+len(lost) > 0 {
			core.Owe(&t.Task)
		}
		core.Finish(&t.Task)
		g.report(t.name, panics, lost)
		return
	}
	g.settle(t, err) // before Finish, so that a waiter sees the canceled group
	core.Finish(&t.Task)
}

// over is true as soon as Wait returns, unless the worker still has to tell the hook about
// an error. That can take long, because the hook is code of the user.
func (t *groupTask[T]) over() bool { return core.IsOver(&t.Task) }

func (t *groupTask[T]) refuse(g *Group) {
	core.Fail(&t.Task, core.NotStarted(t.name, core.Canceled(g.outcome.ctx)))
	t.settle(g)
}

// newPanics returns the panics in err, for report. Call it before the group knows err,
// because after that the panics are old.
func (g *Group) newPanics(err error) []*core.PanicError {
	return slices.Collect(core.NewPanics(g.outcome.ctx, err))
}

// report tells the hook what went wrong in a task of a scope. The owner of a scope can be
// far from its Close, so a panic must not wait for that. lost has the failures that came
// after a Drain had given up. The owner can be gone then.
//
// It runs on the goroutine of the task, so the scope still waits for it.
func (g *Group) report(name string, panics []*core.PanicError, lost []error) {
	for _, err := range slices.Backward(lost) {
		if rest := core.Without(err, hasPanic); rest != nil { // a panic goes to Panicked only
			defer core.ReportLost(g.outcome.ctx, g.hook, name, rest) //nolint:revive,gocritic // all of them must run, also after a Goexit
		}
	}
	core.ReportEach(g.outcome.ctx, g.hook, slices.Values(panics))
}

func hasPanic(err error) bool {
	_, ok := core.AsPanic(err)
	return ok
}

// tooLate is no failure of the scope, which can already have returned its error. So the
// task reports its error if nobody reads it.
func (t *groupTask[T]) tooLate(g *Group) {
	t.f = nil
	core.Fail(&t.Task, core.NotStarted(t.name, ErrClosed))
	core.WatchError(g.outcome.ctx, g.hook, t.name, &t.Task)
	core.Finish(&t.Task)
}

// helperTask runs code of tick; see Spawn.
type helperTask struct {
	link

	name string
	f    func(ctx context.Context, err *error)
}

func (t *helperTask) label() string { return t.name }

func (t *helperTask) run(g *Group) {
	if g.ended("Start", t) {
		t.refuse(g)
		return
	}
	t.call(g, t)
}

// call runs f. self is t, or the extraTask that holds it.
func (t *helperTask) call(g *Group, self runner) {
	var err error
	defer func() {
		if err == nil || !g.scope {
			g.settle(self, err)
			return
		}
		panics := g.newPanics(err)
		g.report(t.name, panics, g.settle(self, err))
	}()
	t.f(g.outcome.ctx, &err)
}

func (t *helperTask) refuse(g *Group) {
	g.settle(t, core.NotStarted(t.name, core.Canceled(g.outcome.ctx)))
}

// extraTask is a helperTask that can be refused without an error; see SpawnExtra.
type extraTask struct{ helperTask }

func (t *extraTask) run(g *Group) {
	if g.ended("Start", t) {
		t.refuse(g)
		return
	}
	t.call(g, t)
}

func (t *extraTask) refuse(g *Group) { g.settle(t, nil) }

// Fail records the error of a task, and cancels the group if needed.
func (g *Group) Fail(err error) { _ = g.outcome.fail(err) }

// HasFailed reports whether the group has recorded a failure.
func (g *Group) HasFailed() bool { return g.outcome.hasFailed() }

// Cleanup is the method Cleanup of tick.Group.
func (g *Group) Cleanup(name string, f func(context.Context) error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.sealed {
		panic(fmt.Sprintf("tick: Cleanup(%q) called after Run returned", name))
	}
	g.cleanups = append(g.cleanups, cleanup{name, f})
}

// runCleanups runs the cleanups, also those that a cleanup adds.
func (g *Group) runCleanups() {
	for c, ok := g.nextCleanup(); ok; c, ok = g.nextCleanup() {
		g.runCleanup(c)
	}
}

// nextCleanup takes the last cleanup. If there is none, it seals the group.
func (g *Group) nextCleanup() (c cleanup, ok bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	n := len(g.cleanups)
	if n == 0 {
		g.sealed = true
		return cleanup{}, false
	}
	c = g.cleanups[n-1]
	g.cleanups[n-1] = cleanup{} // do not keep what it captured
	g.cleanups = g.cleanups[:n-1]
	return c, true
}

func (g *Group) runCleanup(c cleanup) {
	var err error
	returned := false
	defer func() {
		if err != nil {
			g.outcome.add(err)
		}
		if !returned { // c called runtime.Goexit, which must not stop the others
			g.runCleanups()
		}
	}()
	var none struct{}
	core.Exec(context.WithoutCancel(g.outcome.ctx), nil, c.name, core.Single, func(ctx context.Context) (struct{}, error) {
		return none, c.f(ctx)
	}, &none, &err)
	returned = true
}
