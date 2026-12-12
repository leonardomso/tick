package core

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
)

// Task is a started task, and later its result. It is safe for concurrent use.
type Task[T any] struct {
	val      T
	err      error
	finished atomic.Bool // set after val and err, which are then read-only
	mu       sync.Mutex
	done     chan struct{} // created by the first caller that has to wait
}

// Wait waits for the task to finish, and returns its result.
func (t *Task[T]) Wait() (T, error) {
	if done := t.waitChan(); done != nil {
		<-done
	}
	return t.val, t.err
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
	return t.val, t.err
}

// waitChan returns nil if the task has finished. The channel is created here,
// and not with the task, so that a task nobody waits for does not pay for it.
func (t *Task[T]) waitChan() <-chan struct{} {
	if t.finished.Load() {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.finished.Load() {
		return nil
	}
	if t.done == nil {
		t.done = make(chan struct{})
	}
	return t.done
}

// Finish releases the callers that wait for t. Its result must not change after
// that.
func Finish[T any](t *Task[T]) {
	t.mu.Lock()
	t.finished.Store(true)
	done := t.done
	t.mu.Unlock()
	if done != nil {
		close(done)
	}
}

// Fail sets the error of a task that has not finished.
func Fail[T any](t *Task[T], err error) { t.err = err }

// ErrorOf returns the error of a task, for the one who runs it. Others use Wait.
func ErrorOf[T any](t *Task[T]) error { return t.err }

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
