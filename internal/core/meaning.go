package core

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
)

// Meaning is what the error of a piece of work says about that work.
type Meaning uint8

const (
	// Success is the meaning of nil.
	Success Meaning = iota
	// NewPanic is an error with a panic that did not just cancel the context.
	NewPanic
	// Echo is an error that only repeats why the context ended. It can be the
	// panic that canceled the context.
	Echo
	// NeverRan is an error that matches ErrNotStarted, for a reason that is not the
	// end of the context.
	NeverRan
	// Failure is every other error.
	Failure
)

// MeaningOf decides what err means for work that depends on ctx.
//
// The first meaning that fits counts, in the order of the constants. A new panic
// comes before an echo, because one error can hold both. An echo comes before work
// that never ran, because a cancel is also a reason not to start.
//
// ctx is the context that the caller asks about: its own one, or that of its
// parent. An error can be an echo of the first and a failure for the second.
func MeaningOf(ctx context.Context, err error) Meaning {
	if err == nil { // apart, so that Go inlines it: a success then costs no call
		return Success
	}
	return meaningOf(ctx, err)
}

func meaningOf(ctx context.Context, err error) Meaning {
	_, panicked := AsPanic(err)
	if panicked && panickedAnew(ctx, err) {
		return NewPanic
	}
	switch {
	case panicked || Echoes(ctx, err):
		return Echo
	case errors.Is(err, ErrNotStarted):
		return NeverRan
	}
	return Failure
}

// panickedAnew reports whether err holds a panic that did not just cancel ctx.
func panickedAnew(ctx context.Context, err error) bool {
	for p := range NewPanics(ctx, err) {
		return p != nil
	}
	return false
}

// Split returns the separate errors in err for which drop is false. If drop is false
// for err itself, it returns only err.
//
// An error that only repeats a cancel can still hold a failure: a nested RunAll
// joins its failures with the cancel that ended it. If a caller has wrapped such a
// list, Split returns err as a whole, with the words of that caller.
//
// An error of fmt.Errorf with two %w is not a list, but one error of which the parts say
// two things. If one of them is a failure, Split returns that error as a whole.
func Split(err error, drop func(error) bool) []error {
	if !drop(err) {
		return []error{err}
	}
	inner, wrapped := err, false
	for inner != nil && !isList(inner) {
		if facts := factsOf(inner); facts != nil {
			if slices.ContainsFunc(facts, func(e error) bool { return !isReason(e) && len(Split(e, drop)) > 0 }) {
				return []error{err}
			}
			return nil
		}
		inner, wrapped = unwrapOne(inner), true
	}
	if inner == nil {
		return nil
	}
	var kept []error
	for _, e := range inner.(interface{ Unwrap() []error }).Unwrap() { //nolint:forcetypeassert // isList checked it
		if e != nil {
			kept = append(kept, Split(e, drop)...)
		}
	}
	if wrapped && len(kept) > 0 {
		return []error{err}
	}
	return kept
}

// Without returns what err says beside the errors for which drop is true, or nil.
func Without(err error, drop func(error) bool) error {
	if err == nil {
		return nil
	}
	kept := Split(err, drop)
	if len(kept) == 1 {
		return kept[0] // without a list around it
	}
	return errors.Join(kept...)
}

// BesideCancel returns what err says beside the end of ctx, or nil. Use it where the end of
// ctx is no failure, because err can hold a failure too.
func BesideCancel(ctx context.Context, err error) error {
	if MeaningOf(ctx, err) != Echo {
		return err
	}
	return Without(err, func(e error) bool { return MeaningOf(ctx, e) == Echo })
}

// isReason reports whether err is one of the reasons why work stopped or never started.
// Beside another reason, it is no failure.
func isReason(err error) bool {
	return err == ErrNotStarted || err == context.Canceled || err == context.DeadlineExceeded //nolint:errorlint,err113 // only the plain ones
}

// factsType is the type of an error of fmt.Errorf with two %w.
var factsType = reflect.TypeOf(fmt.Errorf("%w: %w", ErrNotStarted, ErrGoexit)) //nolint:gochecknoglobals // fmt does not export it

// isList reports whether err holds separate errors, as that of errors.Join does.
// An error of fmt with two %w does not: "fetch failed: context canceled" is one
// error, and its parts say two things about it.
func isList(err error) bool {
	switch err.(type) { //nolint:errorlint // this walks the tree itself
	case *cancelError:
		return false
	case interface{ Unwrap() []error }:
		return reflect.TypeOf(err) != factsType
	}
	return false
}

// factsOf returns the parts of one error that says several things, or nil.
func factsOf(err error) []error {
	switch e := err.(type) { //nolint:errorlint // this walks the tree itself
	case *cancelError:
		return []error{e.err} // the cause is a reason, whatever it is
	case interface{ Unwrap() []error }:
		if !isList(err) {
			return e.Unwrap()
		}
	}
	return nil
}

// unwrapOne returns the only error that err wraps, or nil.
func unwrapOne(err error) error {
	switch e := err.(type) { //nolint:errorlint // this walks the tree itself
	case *attempted:
		return e.err
	case interface{ Unwrap() error }:
		return e.Unwrap()
	}
	return nil
}
