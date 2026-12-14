package tick

import (
	"context"
	"iter"
	"runtime"
	"time"

	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/group"
	"github.com/leonardomso/tick/internal/item"
	"github.com/leonardomso/tick/internal/loop"
	"github.com/leonardomso/tick/internal/race"
	"github.com/leonardomso/tick/internal/stream"
)

// Limit is the largest number of tasks that run at the same time. It must be at
// least 1.
//
// [PerCPU] is a good limit for work that computes. [NoLimit] removes the limit.
type Limit int

// NoLimit lets all the tasks run at the same time. Use it only if something else
// limits their number, such as a short list. Each task that runs has a goroutine and
// its memory.
//
// It costs no memory itself. [Stream], [StreamUnordered] and [StreamTasks] panic with
// it, because their limit also bounds the results that wait for the reader.
const NoLimit Limit = core.NoLimit

// PerCPU returns one task for each CPU that Go can use now: the value of
// [runtime.GOMAXPROCS]. Use it for tasks that compute. Tasks that wait, for a network
// or a disk, can have a higher limit.
func PerCPU() Limit { return Limit(runtime.GOMAXPROCS(0)) }

// None is the result of a function that has no result. Return None{} and the error.
type None = struct{}

// Task is a started task, and later its result. It is safe for concurrent use.
//
//   - Wait() (T, error) waits for the task to finish, and returns its result.
//   - WaitContext(ctx) (T, error) is like Wait, but stops waiting when ctx ends.
//     The task itself is not canceled.
type Task[T any] = core.Task[T]

// Hook observes tasks, for metrics and traces. Every field is optional. A later
// version may add fields, so use field names when you write a Hook.
//
// The functions run on the goroutine of the task, or of the caller that waits
// for it. Only Stuck, and Lost in most cases, have a goroutine of their own. They must be safe for
// concurrent use. A panic or a [runtime.Goexit] in TaskStart or TaskEnd counts as
// one of the task.
//
//	TaskStart func(ctx context.Context, task TaskInfo) context.Context
//
// tick calls TaskStart before a task runs. The task and TaskEnd get the context
// that it returns, which must derive from ctx. tick does not call it for a task
// that never starts.
//
//	TaskEnd func(ctx context.Context, task TaskInfo, err error)
//
// tick calls TaskEnd after a task returned, panicked or called
// [runtime.Goexit]. err is the error of the task. tick does not call it if
// TaskStart did not return.
//
//	Panicked func(ctx context.Context, err *PanicError)
//
// tick calls Panicked for a panic that might otherwise stay hidden:
//
//   - a panic after which a [Loop] or an [Every] continues
//   - each panic in a pool.Pool, a batch.Batcher or a share.Share
//   - a panic that comes too late for the result of a [Race], a guard.Hedge, a
//     [Stream], a [StreamUnordered] or a [StreamTasks]
//   - each panic in a [Scope], whose owner can read the error much later
//
// If Panicked is nil, tick writes the panic to the log with [log/slog.Default].
// A panic in a [Group] does not come here, because [Run] returns it.
//
//	Lost func(ctx context.Context, task TaskInfo, err error)
//
// tick calls Lost for the error of a pool task that nobody read. The garbage
// collector finds such a task some time after the program has dropped it. So the
// report comes late, and it does not come if the program ends first. Read each error
// that matters, or handle it in the function.
//
//   - tick also calls it for a task of pool.Pool.Go that the pool refused because it
//     was shut down, and for a task that came after [Scope.Close] or [Scope.Drain].
//   - If a task of a [Scope] fails after a Drain has given up, tick calls Lost at once,
//     on the goroutine of the task. A later Close still returns that error. So Lost must
//     not call Close or Drain of that scope, because it would wait for itself.
//   - tick does not call it for a panic, which goes to Panicked, or if the context of
//     the caller ended the task.
//   - ctx is the context of the caller. tick finds no task that this context keeps,
//     such as through a value.
//   - In the other cases, Lost runs on a goroutine of its own. A panic in it goes to the log.
//
// If Lost is nil, tick writes the error to the log with [log/slog.Default]. It does
// this without a hook too.
//
//	StuckAfter time.Duration
//
// StuckAfter is how long a task may run after its cancel, until tick reports it.
// 0 means 10 seconds. Below 0, tick reports no such task.
//
//	Stuck func(ctx context.Context, task TaskInfo)
//
// tick calls Stuck once for each task that ignores its cancel. Such a task still
// runs StuckAfter later, while its owner waits for it. The time starts when the
// context has ended and the owner waits. After the report, the owner waits as
// before.
//
//   - ctx has the values of the task's owner, and it has ended.
//   - Stuck runs on a goroutine of its own, for one task after the other. The owner
//     also waits for Stuck, so it must not block. A panic in it goes to the log.
//   - With nested owners, each one names its own task. The task of the outer owner
//     waits for the inner one, so tick reports both.
//   - The producer of a stream counts as a task. It has the name of the stream, or
//     "StreamTasks".
//
// If Stuck is nil, tick writes a warning with the name of the task to the log with
// [log/slog.Default]. It does this without a hook too.
type Hook = core.Hook

// TaskInfo describes a task to a [Hook]. A later version may add fields.
//
// Its field Name is the name given to the task, or to its pool, batcher or
// share. All the items of a [Map], and all the turns of a [Loop], share one
// name.
type TaskInfo = core.TaskInfo

// WithHook returns a context whose tasks are observed by hook. Nested groups
// inherit it. It replaces a hook that ctx already has; a nil hook removes it.
func WithHook(ctx context.Context, hook *Hook) context.Context {
	return core.WithHook(ctx, hook)
}

// PanicError is the error of a task that panicked.
//
//   - Task string is the name of the task. For one item of a [Map] it includes
//     the index, as in "fetch[3]". For the function passed to [Run] or [RunAll]
//     it is "Run" or "RunAll".
//   - Value any is the value passed to panic.
//   - Stack []byte is the stack of the goroutine at the panic.
//
// Error returns the name of the task and the panic value, without the stack.
//
// It does not unwrap to Value, even if Value is an error. A panic with
// [context.Canceled] is therefore not mistaken for a cancel.
type PanicError = core.PanicError

// Backoff is the wait between two attempts. It starts at Min and doubles each
// time, up to Max. Each wait is then shortened by a random part of up to one
// half, so that many callers do not retry at the same moment.
//
// Min and Max are of type [time.Duration]. A Min of 0 means no wait, and a Max
// of 0 means no maximum. A function that gets a Backoff panics if one of them is
// above 0 and below 1us, because such a number has no unit.
type Backoff = core.Backoff

var (
	// ErrNotStarted is in the error of a task that never ran. Either its
	// context ended first, or something refused it, such as a full pool or an
	// open breaker. It is safe to try again.
	//
	// The error of a function that runs several tasks, such as [Run], [MapAll] or
	// [Stream], is about all of them. It can match if one of them never ran,
	// although others did. If your function returns such an error from its own
	// work, the error of the function matches too.
	ErrNotStarted = core.ErrNotStarted

	// ErrGoexit is in the error of a task that called [runtime.Goexit] instead
	// of returning. testing.T.FailNow does this.
	ErrGoexit = core.ErrGoexit

	// ErrClosed is in the error of a task that came after [Scope.Close] or [Scope.Drain] had
	// been called. It is also in the cancel cause if Close could not wait for the tasks.
	ErrClosed = group.ErrClosed

	// ErrStop is returned by the function of a [Loop] to end the loop without an
	// error.
	ErrStop = loop.ErrStop
)

// Group starts tasks. [Run] and [RunAll] create it; the zero value is not
// usable. Its methods are safe for concurrent use.
type Group group.Group

func (g *Group) engine() *group.Group { return (*group.Group)(g) }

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
	return g.engine().Go(name, f)
}

// Cleanup registers f to run after all tasks have ended, also after a failure
// or a panic. Cleanups run one at a time, the last one first. An error or a
// panic in one does not stop the others.
//
// The context of f has the values of the context of the group, but it never
// ends. Cleanup panics if Run has already returned. The group keeps each f until then, so
// do not register one for each request in the group of a service.
func (g *Group) Cleanup(name string, f func(context.Context) error) {
	g.engine().Cleanup(name, f)
}

// Run calls f with a new group, waits for every task of the group, and returns
// the result of f. Return [None] if there is no result.
//
// The context that f gets is the context of the group, as in each task. Use it for
// everything that f calls or waits for, and not ctx. If not, f does not see that a
// task failed, and Run returns late.
//
// The first failure, of a task or of f, cancels the context of the group. Run
// returns that failure, even if f handled it. If f returns an error that wraps
// the first failure, Run returns the error of f. Run also adds any later panic
// and the errors of cleanups.
//
// If ctx ends and cuts work, the error matches ctx.Err() and [context.Cause].
// Work that finished in spite of it is not an error. If a task that the cancel stopped
// returns more than the error of its context, such as a flush that failed, Run keeps that
// too.
//
// If a task ignores the end of its context, Run waits for it, and Stuck of the [Hook]
// gets its name. Run starts to wait when f has returned. So if f itself ignores the end
// of its context, there is no report. This is also true while f waits in Wait of a
// [Task]. Use WaitContext there.
//
// If f panics, Run waits for the tasks and returns a [PanicError]. If f or a
// cleanup calls [runtime.Goexit], Run cannot return. If a task has panicked
// too, Run then raises that panic again, so that it is not lost.
//
// Run panics if limit is below 1.
func Run[R any](ctx context.Context, limit Limit, f func(context.Context, *Group) (R, error)) (R, error) {
	return group.Run(ctx, int(limit), func(ctx context.Context, g *group.Group) (R, error) { return f(ctx, (*Group)(g)) })
}

// RunAll is like [Run], but a failure does not cancel the other tasks. It
// returns every error, combined with [errors.Join]. A panic is a bug and not an
// expected failure, so it still cancels the group at once.
//
// The group keeps each error until RunAll returns. So do not use RunAll for work that
// never ends.
func RunAll[R any](ctx context.Context, limit Limit, f func(context.Context, *Group) (R, error)) (R, error) {
	return group.RunAll(ctx, int(limit), func(ctx context.Context, g *group.Group) (R, error) { return f(ctx, (*Group)(g)) })
}

// RunJoin is like [Run], but it returns the error of each task that failed, and not only
// the first one. The first failure still cancels the context of the group.
//
// Use it if the tasks that the cancel stops can fail in a way that matters, such as a
// flush that did not work. The error combines them with [errors.Join], the first failure
// first. A task that only returns the error of the canceled context is no failure.
//
// Everything else is the same as for [Run]. For tasks that go on after a failure, use
// [RunAll].
func RunJoin[R any](ctx context.Context, limit Limit, f func(context.Context, *Group) (R, error)) (R, error) {
	return group.RunJoin(ctx, int(limit), func(ctx context.Context, g *group.Group) (R, error) { return f(ctx, (*Group)(g)) })
}

// Scope is a group that lives in a struct, and not in a function. Its owner opens it with
// [Open], starts tasks at any time, and ends it with [Scope.Close] or [Scope.Drain]. The zero
// value is not usable. Its methods are safe for concurrent use.
//
// There are three ways to end it:
//
//   - Close alone, if every task obeys its cancel, and the program may wait for it.
//   - [Scope.Cancel] and then Drain, if it has loops, and the program must stop in time.
//   - Drain alone, if its work ends by itself, and the program must stop in time.
//
// Use [Run] if the tasks can end before your function returns. Run cannot forget to wait,
// and a Scope can: each Open needs a Close or a Drain. Use pool.Pool if a failure of one
// task must not stop the others, such as for the requests of a service.
type Scope group.Scope

func (s *Scope) engine() *group.Scope { return (*group.Scope)(s) }

// Open returns a scope. At most limit of its tasks run at the same time. It is for a type
// with methods such as Start and Stop, which no single function contains.
//
// The context of the scope derives from ctx. So the scope ends with ctx, and a [Hook] of
// ctx sees the tasks. Do not pass the context of one request.
//
// The caller must call [Scope.Close] or [Scope.Drain], also if ctx ends. If not, the cleanups
// never run. A scope whose tasks have all ended holds no goroutine.
//
// Open panics if limit is below 1.
func Open(ctx context.Context, limit Limit) *Scope {
	return (*Scope)(group.Open(ctx, int(limit)))
}

// Go starts f as a task, as [Group.Go] does. It blocks while the scope is at its limit.
//
// The first failure of a task cancels the context of the scope. All later calls of Go then
// return a task whose error matches [ErrNotStarted]. To see a failure before Close, wait for
// the end of [Scope.Context].
//
// Go never panics. After Close or Drain has been called, f does not run, and the error of the task
// matches ErrNotStarted and [ErrClosed]. This is also true for a call from a task of the
// scope. If nobody reads that error, the Lost function of the [Hook] gets it.
func (s *Scope) Go[T any](name string, f func(context.Context) (T, error)) *Task[T] {
	return s.engine().Group().Go(name, f)
}

// Group returns the group of the scope, for [Loop], [Every] and [Group.Cleanup]. A loop
// that starts after Close or Drain does nothing.
func (s *Scope) Group() *Group { return (*Group)(s.engine().Group()) }

// Context returns the context of the tasks. It ends after the first failure, after
// [Scope.Cancel], when the context of [Open] ends, and at the latest when [Scope.Close] or
// [Scope.Drain] returns the final error. If one of them has been called, it can also end
// with the last task, before the cleanups.
// [context.Cause] returns the reason.
func (s *Scope) Context() context.Context { return s.engine().Group().Context() }

// Cancel cancels the context of the tasks, and does not wait. A task that then returns the
// error of its context is no failure. So call Cancel before [Scope.Close] or [Scope.Drain] if
// the tasks run until somebody stops them, as a [Loop] does.
func (s *Scope) Cancel() { s.engine().Cancel() }

// Close ends the scope. It refuses new tasks, waits until all tasks have ended, and runs
// the cleanups. Calls of Go that already wait for the limit are not refused.
//
// Close cancels nothing by itself. So it waits for a [Loop] until [Scope.Cancel] is called.
//
// If ctx ends first, Close cancels the tasks, and still waits for them, so that no
// goroutine stays behind. If this cut work, the error matches ctx.Err() and [ErrClosed]. If
// a task ignores the cancel, Stuck of the [Hook] gets its name, and Close can wait without
// end. Use [Scope.Drain] if the program must stop in time.
//
// Close returns the error of each task that failed, as [RunJoin] does, and the errors of
// the cleanups. It is nil if there is none. A panic is in this error too, but the Panicked
// function of the Hook gets it at once.
//
// You can call Close more than once, also at the same time. Each call waits, and returns
// the same error. A task of the scope must not call Close, because it would wait for itself.
func (s *Scope) Close(ctx context.Context) error { return s.engine().Close(ctx) }

// Drain is like [Scope.Close], but it cancels nothing, and it returns when ctx ends. It
// refuses new tasks, waits until all tasks have ended, runs the cleanups, and returns the
// same error as Close.
//
// If ctx ends first, Drain returns at once, and the tasks go on. No goroutine of Drain
// itself is left. The error matches ctx.Err() and [context.Cause], and it has an
// [UnfinishedError] with the names of the tasks. It also has the failures until then. If all
// tasks have already ended, Drain finishes as normal, also if ctx has ended.
//
// Use Drain if the program must end in time, although a task can ignore its cancel or need
// longer. If all tasks obey their cancel, Close is better, because it leaves none behind.
//
//   - Drain does not stop a [Loop] or an [Every]. Call [Scope.Cancel] first if the scope has
//     one.
//   - Make a new context with a timeout for Drain. The context of a signal has already ended,
//     and Drain would return at once.
//   - A task that fails still cancels the others, also during a Drain. For work that must
//     never be canceled, such as a payment, use pool.Pool.Drain.
//   - To let the tasks finish first, call Drain, then Cancel, and then Drain again. The
//     example ThenCancel shows this.
//
// After a Drain that gave up:
//
//   - The cleanups have not run. They run once, in a later Close or Drain that sees the end
//     of all tasks. If no such call comes, they do not run.
//   - If a task fails, Lost of the [Hook] gets the error at once, because the owner can be
//     gone. A later Close returns it too. A panic goes to Panicked, and not to Lost.
//
// ctx limits the wait for the tasks. It does not limit the cleanups, also if another call
// runs them. A cleanup has a context that never ends, so set a timeout inside. A task also
// counts as running while a function of the Hook gets its panic or its error.
// After the last task, Drain also waits for a Stuck of the Hook that still runs.
//
// You can call Drain and Close in any order, more than once, and at the same time. A task or
// a cleanup of the scope must not call Drain, because it would wait for itself.
func (s *Scope) Drain(ctx context.Context) error { return s.engine().Drain(ctx) }

// UnfinishedError is in the error of [Scope.Drain] if tasks were still running when its
// context ended.
//
//   - Running []string has the names of the tasks that still run, also of loops. It has no
//     order. It is empty if the tasks that are left have not started yet.
//
// Error returns the names.
type UnfinishedError = group.UnfinishedError

// Map calls f for each item, at most limit at a time. It returns the results in
// the order of items.
//
// The first failure or panic cancels the other calls. Map then returns nil and
// the error, as [Run] does. If ctx has already ended and there are items, no
// call starts and the error matches [ErrNotStarted].
//
// To let every item finish and collect all the errors, use [MapAll].
func Map[T, R any](ctx context.Context, limit Limit, name string, items []T, f func(context.Context, T) (R, error)) ([]R, error) {
	return item.Map(ctx, int(limit), name, items, f)
}

// ForEach is like [Map] for a function without a result. To change the items, or if
// there is no slice, use [ForEachIndex].
func ForEach[T any](ctx context.Context, limit Limit, name string, items []T, f func(context.Context, T) error) error {
	return item.ForEach(ctx, int(limit), name, items, f)
}

// ForEachIndex is like [ForEach] for the numbers from 0 to n-1, without a slice of
// them. f gets the index of its item.
//
// Each index goes to one call. So f may write to element i of a slice of the caller
// without a lock. The caller sees these writes after ForEachIndex has returned.
//
// ForEachIndex panics if limit is below 1, or if n is below 0.
func ForEachIndex(ctx context.Context, limit Limit, name string, n int, f func(ctx context.Context, i int) error) error {
	return item.ForEachIndex(ctx, int(limit), name, n, f)
}

// Result is how one item of a [MapAll], or one task of a [CollectAll], ended.
//
//   - Value R is what the function returned. After an error it can be incomplete.
//     If the function did not return, or never ran, it is the zero value.
//   - Err error is nil if the work succeeded.
type Result[R any] = core.Result[R]

// MapAll is like [Map], but an error does not cancel the other calls. It always
// returns one [Result] for each item, in the order of items.
//
// The error joins the errors of all the items with [errors.Join], in the order in
// which they happened. It is nil if every item succeeded.
//
// A panic is a bug and not an expected failure, so it still cancels the other
// calls at once, as in [RunAll]. An item that never ran, because of a panic or
// because ctx ended, has an error that matches [ErrNotStarted]. If the end of ctx
// cuts work, the error of MapAll matches ctx.Err() and [context.Cause].
func MapAll[T, R any](ctx context.Context, limit Limit, name string, items []T, f func(context.Context, T) (R, error)) ([]Result[R], error) {
	return item.MapAll(ctx, int(limit), name, items, f)
}

// Collect runs a number of tasks that is not known at the start, and returns their
// results in the order of the calls of [Collector.Go]. It calls f, which starts the
// tasks, and then waits for all of them.
//
// Use [Map] if you already have all the items, and [Run] if the results have
// different types.
//
// The first failure, of a task or of f, cancels the other tasks and ends the
// context of f. Collect then returns nil and the error, as [Run] does. So f can
// stop its work when its context ends.
//
// If ctx ends and cuts work, the error matches ctx.Err() and [context.Cause].
// Without tasks, the result is empty and not nil.
//
// If f panics, Collect waits for the tasks and returns a [PanicError] with the name
// "Collect". If f calls [runtime.Goexit], Collect cannot return, as [Run].
//
// Collect keeps all results until the end. For results that you can use one by one,
// see [StreamTasks].
//
// Collect panics if limit is below 1.
func Collect[T any](ctx context.Context, limit Limit, f func(ctx context.Context, c *Collector[T]) error) ([]T, error) {
	return group.Collect(ctx, int(limit), func(ctx context.Context, c *group.Collector[T]) error {
		return f(ctx, (*Collector[T])(c))
	})
}

// CollectAll is like [Collect], but an error does not cancel the other tasks. It
// always returns one [Result] for each call of [Collector.Go], in the order of the
// calls. This is also true after an error, a cancel or a panic of f.
//
// The error joins the errors of all the tasks with [errors.Join], in the order in
// which they happened, and the error of f. It is nil if f and every task succeeded.
// An error of f cancels no task.
//
// A panic is a bug and not an expected failure, so it still cancels the other tasks
// at once, as in [RunAll]. A task that never ran, because of a panic or because ctx
// ended, has an error that matches [ErrNotStarted]. If the end of ctx cuts work, the
// error of CollectAll matches ctx.Err() and [context.Cause].
//
// If f panics, the [PanicError] has the name "CollectAll". Everything else is the same
// as for [Collect].
func CollectAll[T any](ctx context.Context, limit Limit, f func(ctx context.Context, c *Collector[T]) error) ([]Result[T], error) {
	return group.CollectAll(ctx, int(limit), func(ctx context.Context, c *group.Collector[T]) error {
		return f(ctx, (*Collector[T])(c))
	})
}

// Collector starts the tasks of a [Collect] or a [CollectAll]. The zero value is not
// usable. Its method is safe for concurrent use.
type Collector[T any] group.Collector[T]

// Go starts f as a task and returns at once. It blocks while limit tasks run.
// After a failure of a Collect, or if the context ended, f never runs and Go returns
// at once. For a CollectAll, only a panic is such a failure.
//
// The result of f gets the place of this call among all calls of Go. If several
// goroutines call Go, that is the order in which the calls began.
//
// The name appears in panics and in the [Hook].
//
// A task may call Go too, but read about limits in the package documentation
// first. Go panics after Collect or CollectAll has waited for the tasks.
func (c *Collector[T]) Go(name string, f func(context.Context) (T, error)) {
	(*group.Collector[T])(c).Go(name, f)
}

// Try calls f on the goroutine of the caller, and returns its result. A panic in f
// becomes a [PanicError] with this name. The [Hook] sees the call as a task.
//
// Use it where a panic must not go further, but the work needs no goroutine of its
// own.
//
// Try always calls f, also if ctx has ended. If f calls [runtime.Goexit], the
// goroutine ends and Try does not return.
func Try[T any](ctx context.Context, name string, f func(context.Context) (T, error)) (T, error) {
	return group.Try(ctx, name, f)
}

// Stream is like [Map] for a sequence of unknown length. When you range over
// the result, it calls f for each item of items, at most limit at a time. It
// yields the results in the order of items.
//
// Nothing starts before the range begins. If you range again, Stream reads
// items again from the start. Each range has its own calls and its own limit.
//
// # Memory
//
// At most limit results are unread at any time. This count includes results
// that f still computes. Stream takes the next item only when there is room for
// its result. So a slow reader slows the input down, and an endless sequence
// uses a fixed amount of memory. If the next result in order is ready, the
// reader gets it, even while items blocks.
//
// # Failures
//
// The first failure in order ends the stream. The reader gets the results
// before it, then the zero value with the error, and then nothing.
//
// The order is that of items, not of time. Suppose that item 5 fails while item
// 3 still runs. The reader first gets the result of item 3, and then the error
// of item 5. If item 3 fails too, the reader gets only that error. So what the
// reader sees does not depend on timing. Items after a failure do not start.
// Calls that already run are canceled when the stream ends.
//
// A panic in f or in items is different, because it cancels the other calls at
// once. The reader gets it as a [PanicError] with the name name[i], after the
// results that come before it in order. A call that the panic cut has no
// result, so the reader gets the panic in its place. If the reader does not see
// the panic, the [Hook] gets it. This happens if the reader left the loop, or
// got an earlier failure first.
//
// # The end
//
// When you leave the loop, Stream cancels the calls and waits for them. This is
// also true for a panic or [runtime.Goexit] in the loop. Then the range
// returns. Stream also waits for items, which runs on its own goroutine. So
// items must end when ctx does.
//
// If ctx ends and cuts work, the last error matches ctx.Err() and
// [context.Cause]. If items has no more items at that moment, the work is
// complete and there is no error. If items panics or calls [runtime.Goexit] after
// the end of ctx, the reader gets only that error.
//
// The hook sees each item under name. Stream panics if limit is below 1 or is
// [NoLimit], when you call it and not later in the range.
func Stream[T, R any](ctx context.Context, limit Limit, name string, items iter.Seq[T], f func(context.Context, T) (R, error)) iter.Seq2[R, error] {
	return stream.New(ctx, int(limit), name, items, f)
}

// StreamUnordered is like [Stream], but yields each result as soon as it is ready. The
// results have the order in which the calls end. So one slow item does not hold back
// the others. While other places are free, StreamUnordered takes more items.
//
// Nothing starts before the range begins, and each range starts again. The limit of
// unread results is that of Stream.
//
// # Failures
//
// The first failure in time is the last value of the stream. The reader gets the
// results that were ready before it, then the zero value with the error, and then
// nothing. Each of these is a failure:
//
//   - f returns an error, panics or calls [runtime.Goexit]
//   - items panics or calls runtime.Goexit
//   - the end of ctx cuts a call, or keeps an item from starting
//
// The failure cancels the other calls at once, and no more items start. A call that
// ends after it has no effect on the stream. The reader does not get its result, also
// if the call succeeded, and its error is lost. But a panic goes to the [Hook].
//
// So what the reader sees depends on timing. Use Stream if it must not.
//
// A result does not say which item it belongs to. If you need that, let f return the
// item too, and add it to each error. Only a [PanicError] has the name name[i], where i
// is the index in items.
//
// # The end
//
// When you leave the loop, StreamUnordered cancels the calls. It waits for them and for
// items, and then the range returns. It does the same after a failure. items does not
// see that cancel, so the range waits longer if items blocks.
//
// If ctx ends and cuts work, the last error matches ctx.Err() and [context.Cause]. If
// items has no more items and all the calls succeed, the work is complete. Then there
// is no error.
//
// The hook sees each item under name. StreamUnordered panics if limit is below 1 or is
// [NoLimit], when you call it and not later in the range.
func StreamUnordered[T, R any](
	ctx context.Context, limit Limit, name string, items iter.Seq[T], f func(context.Context, T) (R, error),
) iter.Seq2[R, error] {
	return stream.Unordered(ctx, int(limit), name, items, f)
}

// Pusher starts the tasks of a [StreamTasks]. The zero value is not usable. Its
// method is safe for concurrent use.
type Pusher[T any] stream.Pusher[T]

// Go starts f as a task. Its result takes the next place in the order. With several
// goroutines, the order is that in which their calls of Go get a place.
//
// Go waits while limit results are unread. This count includes the results that
// tasks still compute. So the loop that ranges over the stream must not call Go.
// A task may call Go, but if the reader waits for that task while there is no
// room, both wait until ctx ends.
//
// If the context of the function of StreamTasks ends first, Go returns at once and
// f never runs. The name appears in panics and in the [Hook].
//
// Go panics if it is called after the function of StreamTasks has returned.
func (s *Pusher[T]) Go(name string, f func(context.Context) (T, error)) {
	(*stream.Pusher[T])(s).Go(name, f)
}

// StreamTasks is like [Stream] for tasks that differ from each other. When you range
// over the result, it calls f, which starts tasks with [Pusher.Go].
// At most limit tasks run at a time. StreamTasks yields the results in the order of
// the calls of Go.
//
// Nothing starts before the range begins. If you range again, StreamTasks calls f
// again. f runs on its own goroutine, so a result that is ready comes out even while
// f blocks. The limit of unread results is that of Stream.
//
// The failures are those of Stream: the first failure in order ends the stream, and
// the reader first gets the results before it. A panic in a task or in f cancels the
// other tasks at once. An error of f comes after the results of all its tasks, and
// cancels none of them. In panics, a task has the name that Go got, and f has the
// name "StreamTasks".
//
// The context of f ends when a task fails, when the reader leaves the loop, or when
// ctx ends. Its cause is then the failure, if there is one. The tasks get another
// context, which such a failure does not end. The range returns after f and the tasks
// have returned, so f must end when its context does.
//
// If ctx ends and cuts work, the last error matches ctx.Err() and [context.Cause].
// That includes a task that Go could not start anymore.
//
// StreamTasks panics if limit is below 1 or is [NoLimit], when you call it and not
// later in the range.
func StreamTasks[T any](ctx context.Context, limit Limit, f func(ctx context.Context, s *Pusher[T]) error) iter.Seq2[T, error] {
	return stream.Tasks(ctx, int(limit), func(ctx context.Context, s *stream.Pusher[T]) error { return f(ctx, (*Pusher[T])(s)) })
}

// Race starts the tasks in order, at most limit at a time, and returns the
// first success. That success cancels the other tasks. Race returns only after
// they have all ended. A task that still waits for a free slot then never
// starts.
//
// If every task fails, Race returns all the errors in the order of tasks,
// joined with [errors.Join]. If ctx ends first, the result matches ctx.Err()
// and [context.Cause]. It matches [ErrNotStarted] only if none of the tasks
// ran.
//
// A panic before a success cancels the other tasks at once, and Race returns
// it. A panic after a success can come from a task that was still running. It
// goes to the Panicked function of the [Hook], because it is not certain that
// somebody reads it. In panics the tasks have the names name[0], name[1] and so
// on. The [Hook] sees name.
//
// Race panics if limit is below 1 or if there are no tasks.
func Race[T any](ctx context.Context, limit Limit, name string, tasks ...func(context.Context) (T, error)) (T, error) {
	return race.Run(ctx, int(limit), name, tasks...)
}

// RestartPolicy says how a [Loop] continues after a panic.
type RestartPolicy struct {
	// MaxPanics is how many panics the loop survives. The next one fails the
	// group. 0 means that the first panic does.
	MaxPanics int
	// Backoff is the wait after a panic.
	Backoff Backoff
	// ResetAfter sets the count of panics back to 0 when this much time has
	// passed since the last one. 0 means never.
	ResetAfter time.Duration
}

// Loop starts a task in g that calls f again and again. It stops when the
// context of g ends, or when f returns [ErrStop]. Both are a normal end. If f joins
// another error with one of them, that error is a failure, and the group gets it.
//
// If f panics, Loop reports the panic to the [Hook] or the log, waits for the
// backoff, and continues. After too many panics it fails the group. Any other
// error of f fails the group at once, as for every task. If you expect some
// errors, wrap f with guard.Retry.
//
// A loop holds one slot of the group until it ends, so the limit must have room
// for it. Loop does not wait between calls, so f must block until it has work.
// The [Hook] sees each call of f as a task.
//
// Loop panics if policy.MaxPanics is below 0. It also panics if a time in policy is
// above 0 and below 1us, because such a number has no unit.
func Loop(g *Group, name string, policy RestartPolicy, f func(context.Context) error) {
	loop.Run(g.engine(), name, loop.Policy(policy), f)
}

// Every is like [Loop], but calls f at a fixed interval. The first call is at
// once. The later calls are due at start + n*interval. So the schedule stays
// exact, however long f takes.
//
// Calls never overlap. If a call runs past the next due time, Every skips the
// times that it missed. The next call is at the next due time. After a panic,
// the next call is at the first due time after the backoff.
//
// Everything else is the same as for [Loop]: ErrStop, a cancel, other errors,
// the count of panics, the reports, and the slot of the group.
//
// Every panics if interval is below 1us, and if [Loop] would panic with policy.
func Every(g *Group, name string, interval time.Duration, policy RestartPolicy, f func(context.Context) error) {
	loop.Every(g.engine(), name, interval, loop.Policy(policy), f)
}
