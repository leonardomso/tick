package core

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
)

// Task is a started task, and later its result. It is safe for concurrent use.
type Task[T any] struct {
	val   T
	err   error
	state atomic.Uint32 // running, awaited or finished
	mu    sync.Mutex    // for the callers that have to wait
	owes  bool          // see Owe. It fits in the gap before done, so it needs no memory
	done  chan struct{} // created by the first of them
}

// The states of a Task. val and err are read-only once it is finished.
const (
	running  = iota
	awaited  // running, and done has been created
	finished // the last state
)

// Wait waits for the task to finish, and returns its result.
func (t *Task[T]) Wait() (T, error) {
	if done := t.waitChan(); done != nil {
		<-done
	}
	if t.err != nil { // tested here, so that a success costs no call
		return t.failure()
	}
	return t.val, nil
}

// WaitContext is like Wait, but stops waiting when ctx ends. The task itself
// is not canceled.
func (t *Task[T]) WaitContext(ctx context.Context) (T, error) {
	if done := t.waitChan(); done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			var zero T
			return zero, Canceled(ctx)
		}
	}
	if t.err != nil { // tested here, so that a success costs no call
		return t.failure()
	}
	return t.val, nil
}

// failure is the result of a task that failed, for a caller that reads it.
//
// The garbage collector must not find t before the error is marked as read. If not, it
// would report an error as lost that this caller gets. See models/lost.
func (t *Task[T]) failure() (T, error) {
	err := seen(t.err)
	runtime.KeepAlive(t)
	return t.val, err
}

// waitChan returns nil if the task has finished. The channel is created here,
// and not with the task, so that a task nobody waits for does not pay for it.
func (t *Task[T]) waitChan() <-chan struct{} {
	if t.state.Load() == finished {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.done == nil {
		t.done = make(chan struct{})
		t.state.CompareAndSwap(running, awaited) // after done, which Finish reads without the lock
	}
	if t.state.Load() == finished {
		return nil // perhaps without a look at done, so nobody would close it
	}
	return t.done
}

// Finish releases the callers that wait for t. Its result must not change after
// that.
func Finish[T any](t *Task[T]) {
	if t.state.Swap(finished) == awaited {
		close(t.done)
	}
}

// Fail sets the error of a task that has not finished.
func Fail[T any](t *Task[T], err error) { t.err = err }

// ErrorOf returns the error of a task, for the one who runs it, before
// [WatchError]. Others use Wait.
func ErrorOf[T any](t *Task[T]) error { return t.err }

// Owe says that the worker of t must still call the hook after [Finish]. That can take long,
// so t is then never over before its worker says so. Call it before Finish.
func Owe[T any](t *Task[T]) { t.owes = true }

// IsOver reports whether t has finished and owes nothing.
func IsOver[T any](t *Task[T]) bool { return t.state.Load() == finished && !t.owes }

// Result is how one task or one item ended, in a list of all of them.
type Result[R any] struct {
	// Value is what the function returned. After an error it can be incomplete. If
	// the function did not return, or never ran, it is the zero value.
	Value R
	// Err is nil if the work succeeded.
	Err error
}

// Single is the index of a task that is not an item of a Map.
const Single = -1

// Exec calls f and stores its result. It turns a panic into a PanicError, and
// calls the hook around f.
//
// If f calls runtime.Goexit, Exec stores ErrGoexit but does not return: the
// goroutine is ending. Callers do their own cleanup in a deferred function.
func Exec[T any](ctx context.Context, hook *Hook, name string, index int, f func(context.Context) (T, error), val *T, err *error) {
	started, returned := false, false
	defer func() {
		if !returned {
			*err = Unreturned(Label(name, index), recover())
		}
		if started {
			hook.end(ctx, name, index, err)
		}
	}()
	if hook != nil {
		ctx = hook.start(ctx, name)
		started = true
	}
	*val, *err = f(ctx)
	if *err != nil { // tested here, because the call costs 1 ns for each item of Map
		TryMethods(*err) // a panic in them is one of f
	}
	returned = true
}

// ExecTask is Exec with the result stored in t. It does not finish t.
func ExecTask[T any](ctx context.Context, hook *Hook, name string, index int, f func(context.Context) (T, error), t *Task[T]) {
	Exec(ctx, hook, name, index, f, &t.val, &t.err)
}

// Label is the name of a task in errors, with its index if it has one.
func Label(name string, index int) string {
	if index == Single {
		return name
	}
	return fmt.Sprintf("%s[%d]", name, index)
}
