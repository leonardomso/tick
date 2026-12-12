package tick

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"runtime/debug"
)

var (
	// ErrNotStarted is in the error of a task that never ran, because its
	// context ended first, or because something refused it, such as a full
	// [Pool] or an open [Breaker]. It is then safe to try again.
	//
	// The error of a [Run], a [RunAll] or a [Stream] is about several tasks. It
	// can match if one of them never ran, although others did. A function that
	// returns such an error from work of its own passes the match on.
	ErrNotStarted = errors.New("tick: task not started")

	// ErrGoexit is in the error of a task that called [runtime.Goexit] instead
	// of returning. testing.T.FailNow does this.
	ErrGoexit = errors.New("tick: task called runtime.Goexit")
)

// PanicError is the error of a task that panicked.
//
// It does not unwrap to Value, even if Value is an error. A panic with
// [context.Canceled] is therefore not mistaken for a cancel.
type PanicError struct {
	// Task is the name of the task. For one item of a [Map] it includes the
	// index, as in "fetch[3]". For the function passed to [Run] or [RunAll] it
	// is "Run" or "RunAll".
	Task string
	// Value is the value passed to panic.
	Value any
	// Stack is the stack of the goroutine at the panic.
	Stack []byte
}

// Error returns the name of the task and the panic value, without the stack.
func (e *PanicError) Error() string {
	return fmt.Sprintf("tick: task %q panicked: %v", e.Task, e.Value)
}

// newPanicError must be called by the deferred function that recovered value,
// so that the stack still contains the panic.
func newPanicError(task string, value any) *PanicError {
	return &PanicError{Task: task, Value: value, Stack: debug.Stack()}
}

// unreturned is the error of a call of name that did not return. recovered is
// what recover gave in the deferred function that noticed: the value of a panic,
// or nil after runtime.Goexit.
func unreturned(name string, recovered any) error {
	if recovered != nil {
		return newPanicError(name, recovered)
	}
	return fmt.Errorf("%w: %q", ErrGoexit, name)
}

func asPanic(err error) (*PanicError, bool) {
	return errors.AsType[*PanicError](err)
}

// panics yields each panic in err, which can hold several, while errors.As stops
// at the first.
func panics(err error) iter.Seq[*PanicError] {
	return func(yield func(*PanicError) bool) { walkPanics(err, yield) }
}

func walkPanics(err error, yield func(*PanicError) bool) bool {
	if p, ok := err.(*PanicError); ok {
		return yield(p)
	}
	switch e := err.(type) {
	case *attempted:
		return walkPanics(e.err, yield)
	case interface{ Unwrap() error }:
		return walkPanics(e.Unwrap(), yield)
	case interface{ Unwrap() []error }:
		for _, inner := range e.Unwrap() {
			if !walkPanics(inner, yield) {
				return false
			}
		}
	}
	return true
}

// newPanics is like panics, without the one that canceled ctx. Work that stops
// because of a panic elsewhere can return that one as its cause.
func newPanics(ctx context.Context, err error) iter.Seq[*PanicError] {
	return func(yield func(*PanicError) bool) {
		cause := context.Cause(ctx)
		for p := range panics(err) {
			if !errors.Is(cause, p) && !yield(p) {
				return
			}
		}
	}
}

// panicked reports whether err holds a panic that did not just cancel ctx.
func panicked(ctx context.Context, err error) bool {
	for p := range newPanics(ctx, err) {
		return p != nil
	}
	return false
}

// cancelError is a cancel that has a cause of its own. It matches both.
type cancelError struct{ err, cause error }

func (e *cancelError) Error() string   { return e.err.Error() + ": " + e.cause.Error() }
func (e *cancelError) Unwrap() []error { return []error{e.err, e.cause} }

// canceled describes why ctx ended. The result always matches ctx.Err(), which
// context.Cause alone does not.
func canceled(ctx context.Context) error {
	err, cause := ctx.Err(), context.Cause(ctx)
	if errors.Is(cause, err) {
		return cause
	}
	return &cancelError{err, cause}
}

// canceledAs is like canceled, but keeps what err, an echo of ctx, says.
func canceledAs(ctx context.Context, err error) error {
	ctxErr, cause := ctx.Err(), context.Cause(ctx)
	switch {
	case !errors.Is(err, ctxErr):
		return &cancelError{ctxErr, err}
	case !errors.Is(err, cause):
		return &cancelError{err, cause}
	}
	return err
}

// attempted is the error of work of which a part ran. It matches all that err
// does, except ErrNotStarted: to try again would repeat that part.
//
// It has no Unwrap, which would let errors.Is find ErrNotStarted after all.
type attempted struct{ err error }

func (e *attempted) Error() string        { return e.err.Error() }
func (e *attempted) Is(target error) bool { return target != ErrNotStarted && errors.Is(e.err, target) }
func (e *attempted) As(target any) bool   { return errors.As(e.err, target) }

// markRan hides ErrNotStarted in err if a part of the work did run.
func markRan(ran bool, err error) error {
	if ran && errors.Is(err, ErrNotStarted) {
		return &attempted{err}
	}
	return err
}

func notStarted(name string, reason error) error {
	return fmt.Errorf("%w: %q: %w", ErrNotStarted, name, reason)
}

// echoes reports whether err only repeats that ctx has ended.
func echoes(ctx context.Context, err error) bool {
	ctxErr := ctx.Err()
	return ctxErr != nil && (errors.Is(err, ctxErr) || errors.Is(err, context.Cause(ctx)))
}
