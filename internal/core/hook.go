package core

import (
	"context"
	"errors"
	"iter"
	"log/slog"
	"slices"
	"time"
)

// Hook observes tasks, for metrics and traces. Every field is optional. A later
// version may add fields, so use field names when you write a Hook.
//
// Callbacks run on the goroutine of the task, or of the caller that waits for
// it, and must be safe for concurrent use. Only Stuck, and Lost in most cases, have a
// goroutine of their own. A panic or a [runtime.Goexit] in TaskStart or TaskEnd counts as one of
// the task.
type Hook struct {
	// TaskStart is called before a task runs. The context it returns is passed
	// to the task and to TaskEnd; it must derive from ctx. It is not called for
	// a task that never starts.
	TaskStart func(ctx context.Context, task TaskInfo) context.Context

	// TaskEnd is called after a task returned, panicked or called
	// [runtime.Goexit]. err is the error of the task. It is not called if
	// TaskStart itself did not return.
	TaskEnd func(ctx context.Context, task TaskInfo, err error)

	// Panicked is called for a panic that might otherwise stay hidden:
	//
	//   - a panic after which a Loop or an Every continues
	//   - each panic in a Pool, a Batcher or a Share
	//   - a panic that comes too late for the result of a Race, a Hedge, a Stream,
	//     a StreamUnordered or a StreamTasks
	//   - each panic in a Scope, whose owner can read the error much later
	//
	// It gets each panic once, also if the error goes through several of these.
	//
	// If it is nil, tick writes the panic to the log with [slog.Default]. A
	// panic in a Group does not come here, because Run returns it.
	Panicked func(ctx context.Context, err *PanicError)

	// Lost is called for the error of a pool task that nobody read. The garbage
	// collector finds such a task some time after the program has dropped it. So the
	// report comes late, and it does not come if the program ends first. Read each
	// error that matters, or handle it in the function.
	//
	// It is also called for a task of Pool.Go that the pool refused because it was
	// shut down, and for a task that came after Scope.Close or Scope.Drain. It is not called
	// for a panic, which goes to Panicked, or if the context of the caller ended the task.
	//
	// If a task of a Scope fails after a Drain has given up, Lost is called at once, on the
	// goroutine of the task. A later Close still returns that error. So Lost must not call
	// Close or Drain of that scope, because it would wait for itself.
	//
	// ctx is the context of the caller. tick finds no task that this context keeps,
	// such as through a value. In the other cases, Lost runs on a goroutine of its own. A
	// panic in it goes to the log.
	//
	// If it is nil, tick writes the error to the log with [slog.Default]. It does this
	// without a hook too.
	Lost func(ctx context.Context, task TaskInfo, err error)

	// StuckAfter is how long a task may run after its cancel, until tick reports it.
	// 0 means 10 seconds. Below 0, tick reports no such task.
	StuckAfter time.Duration

	// Stuck is called once for each task that ignores its cancel. Such a task still
	// runs StuckAfter later, while its owner waits for it. The time starts when the
	// context has ended and the owner waits. After the report, the owner waits as
	// before.
	//
	// ctx has the values of the task's owner, and it has ended. Stuck runs on a
	// goroutine of its own, for one task after the other. The owner also waits for
	// Stuck, so it must not block. A panic in it goes to the log.
	//
	// If it is nil, tick writes a warning with the name of the task to the log with
	// [slog.Default]. It does this without a hook too.
	Stuck func(ctx context.Context, task TaskInfo)
}

// TaskInfo describes a task to a [Hook]. A later version may add fields.
type TaskInfo struct {
	// Name is the name given to the task, or to its Pool, Batcher or Share. All
	// the items of a Map, and all the turns of a Loop, share one name.
	Name string
}

type hookKey struct{}

// WithHook returns a context whose tasks are observed by hook. Nested groups
// inherit it. It replaces a hook that ctx already has; a nil hook removes it.
func WithHook(ctx context.Context, hook *Hook) context.Context {
	return context.WithValue(ctx, hookKey{}, hook)
}

// HookFrom returns the hook of ctx, or nil.
func HookFrom(ctx context.Context) *Hook {
	hook, _ := ctx.Value(hookKey{}).(*Hook)
	return hook
}

// SeesTasks reports whether h has a function for the start or the end of a task. h can
// be nil.
func SeesTasks(h *Hook) bool { return h != nil && (h.TaskStart != nil || h.TaskEnd != nil) }

func (h *Hook) start(ctx context.Context, name string) context.Context {
	if h.TaskStart == nil {
		return ctx
	}
	if next := h.TaskStart(ctx, TaskInfo{Name: name}); next != nil {
		return next
	}
	return ctx
}

// end calls TaskEnd, and adds to err what goes wrong in it. It takes a pointer
// because it does not return if TaskEnd calls runtime.Goexit.
func (h *Hook) end(ctx context.Context, name string, index int, err *error) {
	if h.TaskEnd == nil {
		return
	}
	returned := false
	defer func() {
		if !returned {
			*err = errors.Join(*err, Unreturned(Label(name, index), recover()))
		}
	}()
	h.TaskEnd(ctx, TaskInfo{Name: name}, *err)
	returned = true
}

// report makes a panic visible when nobody is certain to read its error. h can
// be nil. A hook gets the same panic only once, and so does the log.
func (h *Hook) report(ctx context.Context, p *PanicError) {
	if h == nil || h.Panicked == nil {
		if p.reports.claim(nil) {
			logPanic(ctx, p)
		}
		return
	}
	if !p.reports.claim(h) {
		return
	}
	defer func() {
		if v := recover(); v != nil {
			logPanic(ctx, p)
			logPanic(ctx, newPanicError(p.Task, v))
		}
	}()
	h.Panicked(ctx, p)
}

// ReportAll reports each panic in err, except one that only canceled ctx. hook
// can be nil.
func ReportAll(ctx context.Context, hook *Hook, err error) {
	if _, ok := AsPanic(err); ok { // without a panic this must not allocate
		ReportEach(ctx, hook, NewPanics(ctx, err))
	}
}

// ReportEach reports each panic, the first one first, also if Panicked calls
// runtime.Goexit: the deferred calls that remain still run then.
func ReportEach(ctx context.Context, hook *Hook, panics iter.Seq[*PanicError]) {
	for _, p := range slices.Backward(slices.Collect(panics)) {
		defer hook.report(ctx, p) //nolint:revive,gocritic // all of them must run, also after a Goexit
	}
}

func logPanic(ctx context.Context, p *PanicError) {
	slog.ErrorContext(ctx, "tick: task panicked", "task", p.Task, "panic", p.Value, "stack", string(p.Stack))
}
