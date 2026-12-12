package core

import (
	"context"
	"errors"
	"fmt"
	"reflect"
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
func Split(err error, drop func(error) bool) []error {
	if !drop(err) {
		return []error{err}
	}
	inner, wrapped := err, false
	for inner != nil && !isList(inner) {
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
