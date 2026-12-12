package tick

import (
	"context"
	"errors"
	"iter"
	"log/slog"
	"slices"
)

// Hook observes tasks, for metrics and traces. Every field is optional. A later
// version may add fields, so use field names when you write a Hook.
//
// Callbacks run on the goroutine of the task, or of the caller that waits for
// it, and must be safe for concurrent use. A panic or a [runtime.Goexit] in
// TaskStart or TaskEnd counts as one of the task.
type Hook struct {
	// TaskStart is called before a task runs. The context it returns is passed
	// to the task and to TaskEnd; it must derive from ctx. It is not called for
	// a task that never starts.
	TaskStart func(ctx context.Context, task TaskInfo) context.Context

	// TaskEnd is called after a task returned, panicked or called
	// [runtime.Goexit]. err is the error of the task. It is not called if
	// TaskStart itself did not return.
	TaskEnd func(ctx context.Context, task TaskInfo, err error)

	// Panicked is called for a panic that might otherwise stay hidden: one that
	// [Loop] or [Every] recovers from, any panic in a [Pool], a [Batcher] or a
	// [Share], and one that comes too late for the result of a [Race], a [Hedge]
	// or a [Stream]. If it is nil, tick logs the panic with [slog.Default].
	// Panics in a [Group] are returned by [Run] instead.
	Panicked func(ctx context.Context, err *PanicError)
}

// TaskInfo describes a task to a [Hook]. A later version may add fields.
type TaskInfo struct {
	// Name is the name given to the task, the [Pool] or the [Batcher]. All the
	// items of a [Map], and all the turns of a [Loop], share one name.
	Name string
}

type hookKey struct{}

// WithHook returns a context whose tasks are observed by hook. Nested groups
// inherit it. It replaces a hook that ctx already has; a nil hook removes it.
func WithHook(ctx context.Context, hook *Hook) context.Context {
	return context.WithValue(ctx, hookKey{}, hook)
}

func hookFrom(ctx context.Context) *Hook {
	hook, _ := ctx.Value(hookKey{}).(*Hook)
	return hook
}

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
			*err = errors.Join(*err, unreturned(label(name, index), recover()))
		}
	}()
	h.TaskEnd(ctx, TaskInfo{Name: name}, *err)
	returned = true
}

// report makes a panic visible when nobody is certain to read its error.
func (h *Hook) report(ctx context.Context, p *PanicError) {
	if h == nil || h.Panicked == nil {
		logPanic(ctx, p)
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

// reportAll reports each panic in err, except one that only canceled ctx.
func (h *Hook) reportAll(ctx context.Context, err error) {
	if _, ok := asPanic(err); ok { // without a panic this must not allocate
		h.reportEach(ctx, newPanics(ctx, err))
	}
}

// reportEach reports each panic, the first one first, also if Panicked calls
// runtime.Goexit: the deferred calls that remain still run then.
func (h *Hook) reportEach(ctx context.Context, panics iter.Seq[*PanicError]) {
	for _, p := range slices.Backward(slices.Collect(panics)) {
		defer h.report(ctx, p)
	}
}

func logPanic(ctx context.Context, p *PanicError) {
	slog.ErrorContext(ctx, "tick: task panicked", "task", p.Task, "panic", p.Value, "stack", string(p.Stack))
}
