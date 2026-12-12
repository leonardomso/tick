// Package group runs tasks that end together. It is the engine of tick.Run, and of
// all the parts that run on a group.
package group

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

// Group starts tasks. [Run], [RunAll] and [New] create it.
type Group struct {
	ctx     context.Context
	cancel  context.CancelCauseFunc
	hook    *core.Hook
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
	run(g *Group)
	refuse(g *Group) // instead of run, if the context ended first
}

type cleanup struct {
	name string
	f    func(context.Context) error
}

// Run is tick.Run.
func Run[R any](ctx context.Context, limit int, f func(*Group) (R, error)) (R, error) {
	return run(ctx, limit, false, "Run", f)
}

// RunAll is tick.RunAll.
func RunAll[R any](ctx context.Context, limit int, f func(*Group) (R, error)) (R, error) {
	return run(ctx, limit, true, "RunAll", f)
}

func run[R any](ctx context.Context, limit int, collect bool, name string, f func(*Group) (R, error)) (result R, err error) {
	core.CheckLimit(limit)
	g := New(ctx, limit, collect)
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
			all := g.result()
			for p := range core.NewPanics(ctx, all) {
				panic(fmt.Sprintf("%v\n\n%s", all, p.Stack))
			}
		}()
		err = g.Finish(err)
		finished = true
	}()
	result, err = f(g)
	core.TryMethods(err) // a panic in them is one of f
	returned = true
	return result, err
}

// New returns a group whose owner calls [Group.Leave] or [Group.Finish] itself. It
// is for code that cannot use Run. collect is the behavior of RunAll.
func New(ctx context.Context, limit int, collect bool) *Group {
	g := &Group{
		hook:    core.HookFrom(ctx),
		limit:   int64(limit),
		collect: collect,
		tasks:   make(chan runner),
	}
	g.ctx, g.cancel = context.WithCancelCause(ctx)
	g.gate.Open()
	g.workers.Add(1) // left when tasks is closed, so that Wait cannot race with Add
	return g
}

// Context is the context of the tasks.
func (g *Group) Context() context.Context { return g.ctx }

// Hook is the hook of the group, or nil.
func (g *Group) Hook() *core.Hook { return g.hook }

// Cancel cancels the tasks with a cause.
func (g *Group) Cancel(cause error) { g.cancel(cause) }

// Enter makes the group wait for one more user, until that user calls
// [Group.Leave]. The caller must be a user of the group itself.
func (g *Group) Enter() { g.gate.Enter() }

// Finish waits for the tasks, runs the cleanups and returns the final error.
func (g *Group) Finish(err error) error {
	g.endBody(err)
	g.setEnding()
	g.Leave()
	g.workers.Wait()
	if trace.On {
		g.step("Return", nil, nil)
	}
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

func (g *Group) endBody(err error) {
	if trace.On {
		done := trace.Order()
		defer done()
		defer func() { g.step("BodyEnds", nil, trace.State{stateEnded: g.ctx.Err() != nil}) }()
	}
	if err != nil {
		g.failBody(err)
	}
}

func (g *Group) setEnding() {
	if trace.On {
		done := trace.Order()
		defer done()
		defer g.step("Ending", nil, trace.State{"ending": true})
	}
	g.ending.Store(true)
}

// Go is the method Go of tick.Group.
func (g *Group) Go[T any](name string, f func(context.Context) (T, error)) *core.Task[T] {
	return Start(g, name, core.Single, f)
}

// Start is like Go, for item index of a task.
func Start[T any](g *Group, name string, index int, f func(context.Context) (T, error)) *core.Task[T] {
	t := &groupTask[T]{name: name, index: index, f: f}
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
	g.add(name, &helperTask{name: name, f: f, extra: true})
}

func (g *Group) add(name string, t runner) {
	if !g.gate.Enter() {
		panic(fmt.Sprintf("tick: task %q started after Run had waited for the tasks", name))
	}
	if !g.submit(t) {
		t.refuse(g)
		g.Leave()
	}
}

// submit hands t to a worker. It reports false if the context ended first.
func (g *Group) submit(t runner) bool {
	if g.ended("Look", t) {
		return false
	}
	if g.pass(t) {
		return true
	}
	if g.takeSlot(t) {
		g.startWorker(t)
		return true
	}
	// A worker that ends gives up its slot and then looks at blocked; this does
	// the same in the other order. One of the two always sees the other.
	g.addBlocked("Block", t, 1)
	defer g.addBlocked("Unblock", t, -1)
	if g.takeSlot(t) {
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

// ended reports whether the context has ended. action is the name of the step in
// the model.
func (g *Group) ended(action string, t runner) bool {
	if trace.On {
		done := trace.Order()
		defer done()
	}
	ended := g.ctx.Err() != nil
	if trace.On {
		g.step(action, t, trace.State{stateEnded: ended})
	}
	return ended
}

// pass hands t to an idle worker, if there is one.
func (g *Group) pass(t runner) bool {
	if trace.On {
		done := trace.Order()
		defer done()
	}
	select {
	case g.tasks <- t:
		if trace.On {
			g.step("Pass", t, nil)
		}
		return true
	default:
		if trace.On {
			g.step("NoWorker", t, nil)
		}
		return false
	}
}

// takeSlot takes a slot for t, or for a worker that ends if t is nil.
func (g *Group) takeSlot(t runner) bool {
	if trace.On {
		done := trace.Order()
		defer done()
	}
	for n := g.started.Load(); n < g.limit; n = g.started.Load() {
		if g.started.CompareAndSwap(n, n+1) {
			if trace.On {
				g.step("TakeSlot", t, trace.State{stateStarted: n + 1})
			}
			return true
		}
	}
	if trace.On {
		g.step("Full", t, trace.State{stateStarted: g.limit})
	}
	return false
}

func (g *Group) addBlocked(action string, t runner, n int64) {
	if trace.On {
		done := trace.Order()
		defer done()
	}
	n = g.blocked.Add(n)
	if trace.On {
		g.step(action, t, trace.State{stateBlocked: n})
	}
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
	if trace.On && first == nil {
		g.step("Respawn", nil, nil)
	}
	for t, ok := first, true; ok; t, ok = <-g.tasks {
		if t != nil {
			t.run(g)
		}
		if g.giveUpSlot() && (!g.hasBlocked() || !g.takeSlot(nil)) {
			return
		}
	}
	if trace.On {
		g.step("Closed", nil, nil)
	}
}

// Ended lets Run return.
func (w *groupWorker) Ended() {
	if trace.On {
		done := trace.Order()
		defer done()
		(*Group)(w).step("Ended", nil, nil)
	}
	w.workers.Done()
}

// giveUpSlot gives the slot of a worker back if f has returned.
func (g *Group) giveUpSlot() bool {
	if trace.On {
		done := trace.Order()
		defer done()
	}
	ending := g.ending.Load()
	if ending {
		g.started.Add(-1)
	}
	if trace.On {
		g.step("Check", nil, trace.State{"ending": ending, stateStarted: g.started.Load()})
	}
	return ending
}

func (g *Group) hasBlocked() bool {
	if trace.On {
		done := trace.Order()
		defer done()
	}
	n := g.blocked.Load()
	if trace.On {
		g.step("Peek", nil, trace.State{stateBlocked: n})
	}
	return n > 0
}

// Leave closes the group once f and all tasks are done. Nobody can send on
// tasks at that point, because every sender has entered the gate.
func (g *Group) Leave() {
	if g.gate.Leave() {
		close(g.tasks)
		g.workers.Done()
	}
}

// groupTask is the task and all it needs to run, in one allocation.
type groupTask[T any] struct {
	core.Task[T]

	name  string
	index int
	f     func(context.Context) (T, error)
}

func (t *groupTask[T]) run(g *Group) {
	defer g.Leave()
	// The context can end while the task is handed over. It must not start then.
	if g.ended("Start", t) {
		t.refuse(g)
		return
	}
	defer t.settle(g)
	core.ExecTask(g.ctx, g.hook, t.name, t.index, t.f, &t.Task)
}

func (t *groupTask[T]) settle(g *Group) {
	t.f = nil                          // the caller may keep the task; do not keep what f captured
	g.settle(t, core.ErrorOf(&t.Task)) // before Finish, so that a waiter sees the canceled group
	core.Finish(&t.Task)
}

func (t *groupTask[T]) refuse(g *Group) {
	core.Fail(&t.Task, core.NotStarted(core.Label(t.name, t.index), core.Canceled(g.ctx)))
	t.settle(g)
}

// helperTask runs code of tick; see Spawn.
type helperTask struct {
	name  string
	f     func(ctx context.Context, err *error)
	extra bool // see SpawnExtra
}

func (t *helperTask) run(g *Group) {
	defer g.Leave()
	if g.ended("Start", t) {
		t.refuse(g)
		return
	}
	var err error
	defer func() { g.settle(t, err) }()
	t.f(g.ctx, &err)
}

func (t *helperTask) refuse(g *Group) {
	var err error
	if !t.extra {
		err = core.NotStarted(t.name, core.Canceled(g.ctx))
	}
	g.settle(t, err)
}

// settle records how t ended.
func (g *Group) settle(t runner, err error) {
	if trace.On {
		done := trace.Order()
		defer done()
		defer func() { g.step("Settle", t, trace.State{stateEnded: g.ctx.Err() != nil}) }()
	}
	if err != nil {
		g.Fail(err)
	}
}

// Fail records the error of a task, and cancels the group if needed.
func (g *Group) Fail(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.record(err)
}

// HasFailed reports whether the group has recorded a failure.
func (g *Group) HasFailed() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.errs) > 0
}

func (g *Group) record(err error) {
	g.noteParent()
	first := len(g.errs) == 0
	known, fresh := g.judge(err)
	if !known { // no call of Split, because one more frame makes the stack of a new worker grow
		g.keep(err, first, fresh)
		return
	}
	for _, e := range core.Split(err, g.knows) {
		g.keep(e, first, g.hasNewPanic(e))
	}
}

// keep records err, or a part of it. first says that no error came before, and
// fresh that err holds a new panic.
func (g *Group) keep(err error, first, fresh bool) {
	if g.collect || fresh || first {
		g.errs = append(g.errs, err)
	}
	if !g.collect || fresh {
		g.stop(err)
	}
}

// judge reports whether err says nothing new: only that the context ended, or a
// panic that another task returned too. fresh reports whether err holds a panic
// that is not recorded yet.
func (g *Group) judge(err error) (known, fresh bool) {
	switch core.MeaningOf(g.ctx, err) {
	case core.Echo:
		return true, false
	case core.NewPanic:
		fresh = g.hasNewPanic(err)
		return !fresh, fresh
	case core.Success, core.NeverRan, core.Failure:
	}
	return false, false
}

func (g *Group) knows(err error) bool {
	known, _ := g.judge(err)
	return known
}

// stop cancels the group because of a failure.
func (g *Group) stop(err error) {
	g.failed = g.failed || g.ctx.Err() == nil
	g.cancel(err)
}

// hasNewPanic reports whether err holds a panic that is not recorded yet.
func (g *Group) hasNewPanic(err error) bool {
	for p := range core.NewPanics(g.ctx, err) {
		if !slices.ContainsFunc(g.errs, func(e error) bool { return errors.Is(e, p) }) {
			return true
		}
	}
	return false
}

// noteParent records that the context ended, unless a failure did it.
func (g *Group) noteParent() {
	if g.cut == nil && !g.failed && g.ctx.Err() != nil {
		g.cut = core.Canceled(g.ctx)
	}
}

// failBody records the error that the function passed to Run returned. It often
// wraps the errors of tasks, which are already recorded. It then replaces them,
// to keep what f added.
func (g *Group) failBody(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	echo := core.Echoes(g.ctx, err)
	if echo {
		g.noteParent()
	}
	rest, refusal := without(g.errs, err)
	switch {
	case echo && g.cut != nil:
		g.errs, g.cut = rest, core.CanceledAs(g.ctx, err)
	case len(rest) == len(g.errs):
		g.record(err)
	case echo && refusal:
		h := hold(g.errs)
		for _, e := range core.Split(err, g.knows) {
			if !h.holds(e) || g.hasNewPanic(e) {
				g.record(e)
			}
		}
	default: // old failures do not show that the parent context cut any work
		fresh := g.hasNewPanic(err)
		rest = append(rest, err)
		g.errs = rest
		if fresh {
			g.noteParent()
			g.stop(err)
		}
	}
}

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
			g.mu.Lock()
			g.errs = append(g.errs, err)
			g.mu.Unlock()
		}
		if !returned { // c called runtime.Goexit, which must not stop the others
			g.runCleanups()
		}
	}()
	var none struct{}
	core.Exec(context.WithoutCancel(g.ctx), nil, c.name, core.Single, func(ctx context.Context) (struct{}, error) {
		return none, c.f(ctx)
	}, &none, &err)
	returned = true
}
