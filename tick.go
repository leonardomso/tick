package tick

import (
	"context"

	"github.com/leonardomso/tick/internal/core"
)

// Limit is the largest number of tasks that run at the same time. It must be at
// least 1.
type Limit int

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
// for it. They must be safe for concurrent use. A panic or a [runtime.Goexit]
// in TaskStart or TaskEnd counts as one of the task.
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
//   - a panic that comes too late for the result of a [Race], a guard.Hedge or
//     a [Stream]
//
// If Panicked is nil, tick writes the panic to the log with [log/slog.Default].
// A panic in a [Group] does not come here, because [Run] returns it.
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
// of 0 means no maximum.
type Backoff = core.Backoff

var (
	// ErrNotStarted is in the error of a task that never ran. Either its
	// context ended first, or something refused it, such as a full pool or an
	// open breaker. It is safe to try again.
	//
	// The error of a [Run], a [RunAll] or a [Stream] is about several tasks. It
	// can match if one of them never ran, although others did. If your function
	// returns such an error from its own work, the error of the function
	// matches too.
	ErrNotStarted = core.ErrNotStarted

	// ErrGoexit is in the error of a task that called [runtime.Goexit] instead
	// of returning. testing.T.FailNow does this.
	ErrGoexit = core.ErrGoexit
)
