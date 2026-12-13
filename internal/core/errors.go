package core

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"reflect"
	"runtime/debug"
	"slices"
	"sync"
)

var (
	// ErrNotStarted is in the error of a task that never ran. Either its
	// context ended first, or something refused it, such as a full Pool or an
	// open Breaker. It is safe to try again.
	//
	// The error of a Run, a RunAll or a Stream is about several tasks. It can
	// match if one of them never ran, although others did. If your function
	// returns such an error from its own work, the error of the function
	// matches too.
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
	// Task is the name of the task. For one item of a Map it includes the
	// index, as in "fetch[3]". For the function passed to Run or RunAll it
	// is "Run" or "RunAll".
	Task string
	// Value is the value passed to panic.
	Value any
	// Stack is the stack of the goroutine at the panic.
	Stack []byte

	reports *reports // who has seen it; nil if a user made the PanicError
}

// reports remembers the hooks that got a panic. One error can go through several
// parts of tick that each report it, such as a shared call inside another one. For
// the hook that is one panic.
type reports struct {
	mu    sync.Mutex
	hooks []*Hook // nil stands for the log
}

// claim reports whether hook has not got the panic yet. It answers true only once
// for each hook.
func (r *reports) claim(hook *Hook) bool {
	if r == nil {
		return true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if slices.Contains(r.hooks, hook) {
		return false
	}
	r.hooks = append(r.hooks, hook)
	return true
}

// Error returns the name of the task and the panic value, without the stack.
func (e *PanicError) Error() string {
	return fmt.Sprintf("tick: task %q panicked: %v", e.Task, e.Value)
}

// newPanicError must be called by the deferred function that recovered value,
// so that the stack still contains the panic.
func newPanicError(task string, value any) *PanicError {
	return &PanicError{Task: task, Value: value, Stack: debug.Stack(), reports: &reports{}}
}

// Unreturned is the error of a call of name that did not return. recovered is
// the result of recover in the deferred function that noticed it. That is the
// value of a panic, or nil after runtime.Goexit.
func Unreturned(name string, recovered any) error {
	if recovered != nil {
		return newPanicError(name, recovered)
	}
	return fmt.Errorf("%w: %q", ErrGoexit, name)
}

// AsPanic finds the first panic in err.
func AsPanic(err error) (*PanicError, bool) {
	return errors.AsType[*PanicError](err)
}

// panics yields each panic in err, which can hold several, while errors.As stops
// at the first.
func panics(err error) iter.Seq[*PanicError] {
	return func(yield func(*PanicError) bool) { walkPanics(err, yield) }
}

func walkPanics(err error, yield func(*PanicError) bool) bool {
	if p, ok := err.(*PanicError); ok { //nolint:errorlint // this walks the tree itself
		return yield(p)
	}
	switch e := err.(type) { //nolint:errorlint // this walks the tree itself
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

// NewPanics is like panics, without the one that canceled ctx. Work that stops
// because of a panic elsewhere can return that one as its cause.
func NewPanics(ctx context.Context, err error) iter.Seq[*PanicError] {
	return func(yield func(*PanicError) bool) {
		cause := causeOf(ctx)
		for p := range panics(err) {
			if !errors.Is(cause, p) && !yield(p) {
				return
			}
		}
	}
}

// cancelError is a cancel that has a cause of its own. It matches both. err is what
// somebody said about the cancel, and cause adds what is missing in it.
type cancelError struct{ err, cause error }

func (e *cancelError) Error() string   { return e.err.Error() + ": " + e.cause.Error() }
func (e *cancelError) Unwrap() []error { return []error{e.err, e.cause} }

// Canceled describes why ctx ended. The result always matches ctx.Err(), which
// context.Cause alone does not.
func Canceled(ctx context.Context) error {
	err, cause := ctx.Err(), causeOf(ctx)
	if errors.Is(cause, err) {
		return cause
	}
	return &cancelError{err, cause}
}

// CanceledAs is like Canceled, but keeps what err, an echo of ctx, says.
func CanceledAs(ctx context.Context, err error) error {
	ctxErr, cause := ctx.Err(), causeOf(ctx)
	switch {
	case !errors.Is(err, ctxErr):
		return &cancelError{err, ctxErr}
	case !Matches(err, cause):
		return &cancelError{err, cause}
	}
	return err
}

// SaysCancel reports whether err, an echo of ctx, says nothing but the end of ctx. If not,
// somebody has added words to it, such as "copy table users: context canceled".
func SaysCancel(ctx context.Context, err error) bool {
	if c, ok := err.(*cancelError); ok { //nolint:errorlint // an error that wraps it has words
		return SaysCancel(ctx, c.err) && SaysCancel(ctx, c.cause)
	}
	return Matches(ctx.Err(), err) || Matches(causeOf(ctx), err)
}

// attempted is the error of work of which a part ran. It matches all that err
// does, except ErrNotStarted: to try again would repeat that part.
//
// It has no Unwrap, which would let errors.Is find ErrNotStarted after all.
type attempted struct{ err error }

func (e *attempted) Error() string        { return e.err.Error() }
func (e *attempted) Is(target error) bool { return target != ErrNotStarted && errors.Is(e.err, target) }
func (e *attempted) As(target any) bool   { return errors.As(e.err, target) }

// MarkRan hides ErrNotStarted in err if a part of the work did run.
func MarkRan(ran bool, err error) error {
	if ran && errors.Is(err, ErrNotStarted) {
		return &attempted{err}
	}
	return err
}

// NotStarted is the error of a task that never ran, for reason.
func NotStarted(name string, reason error) error {
	return fmt.Errorf("%w: %q: %w", ErrNotStarted, name, reason)
}

// Echoes reports whether err repeats that ctx has ended. It can say more than that:
// see [MeaningOf].
func Echoes(ctx context.Context, err error) bool {
	ctxErr := ctx.Err()
	return ctxErr != nil && (errors.Is(err, ctxErr) || Matches(err, causeOf(ctx)))
}

// Matches is errors.Is for a target that a user made. errors.Is panics if the
// target holds a value that cannot be compared, such as a slice in a field of type
// any. Such a target matches nothing.
func Matches(err, target error) bool {
	return reflect.ValueOf(target).Comparable() && errors.Is(err, target)
}

// errNobody matches no error.
var errNobody = errors.New("tick: nobody")

// TryMethods calls the methods of err that tick needs later, and that a user wrote.
// Call it where a panic belongs to the function that returned err. Later, such a
// panic could end the program, or keep a lock.
//
// [Exec] does this for every function of a user. So other code can look at such an
// error without a protection of its own.
func TryMethods(err error) {
	if err == nil {
		return
	}
	_, _ = AsPanic(err)
	for _, target := range [...]error{errNobody, ErrNotStarted, context.Canceled} {
		_ = errors.Is(err, target) // errNobody visits the whole tree
	}
}

// causeOf is context.Cause. If the methods of the cause panic, it returns another
// error with that panic in its text.
func causeOf(ctx context.Context) (cause error) {
	cause = context.Cause(ctx)
	defer func() {
		if v := recover(); v != nil {
			cause = fmt.Errorf("tick: the cause of the cancel panicked: %v", v) //nolint:err113 // there is no cause to match
		}
	}()
	TryMethods(cause)
	return cause
}
