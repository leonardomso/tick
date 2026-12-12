package group

import (
	"errors"
	"reflect"
	"slices"

	"github.com/leonardomso/tick/internal/core"
)

// without returns the recorded errors that err, the error of the body, does not
// hold yet.
//
// Two tasks can fail with the same value. So each place in err stands for only one
// recorded error. A panic is different: it is one event, however often it appears.
//
// refusal reports whether err says that a task of the body did not start. The
// reason for that is not a failure that the body returns, so it stays in rest.
func without(recorded []error, err error) (rest []error, refusal bool) {
	if len(recorded) == 0 {
		return recorded, false
	}
	h := held{rest: slices.Clone(recorded)}
	h.walk(err, true)
	if h.refusal {
		return h.rest, true
	}
	// Some errors do not show what they hold, and only have a method Is.
	return slices.DeleteFunc(h.rest, func(e error) bool {
		if !reflect.ValueOf(e).Comparable() || !errors.Is(err, e) {
			return false
		}
		_, panicked := core.AsPanic(e)
		return panicked || !slices.ContainsFunc(h.seen, func(s error) bool { return same(s, e) })
	}), false
}

// held walks over an error and all the errors that it wraps.
type held struct {
	rest    []error // the recorded errors that were not found yet
	seen    []error
	refusal bool
}

// walk visits err. count is false inside an error that was found: what a failure
// wraps is a part of that failure, and not another one.
func (h *held) walk(err error, count bool) {
	h.seen = append(h.seen, err)
	if count {
		if i := slices.IndexFunc(h.rest, func(e error) bool { return same(err, e) }); i >= 0 {
			h.rest = slices.Delete(h.rest, i, i+1)
			count = false
		}
	}
	inner := unwrap(err)
	if count && slices.Contains(inner, core.ErrNotStarted) {
		h.refusal = true
		return
	}
	for _, e := range inner {
		if e != nil {
			h.walk(e, count)
		}
	}
}

func unwrap(err error) []error {
	switch e := err.(type) { //nolint:errorlint // held walks over the errors itself
	case interface{ Unwrap() error }:
		return []error{e.Unwrap()}
	case interface{ Unwrap() []error }:
		return e.Unwrap()
	}
	return nil
}

// same reports whether a and b are the same error. Unlike ==, it does not panic for
// an error that holds a slice or a map.
func same(a, b error) bool {
	if reflect.ValueOf(b).Comparable() {
		return a == b //nolint:errorlint,err113 // held walks over the errors itself
	}
	return reflect.DeepEqual(a, b) //nolint:govet // == would panic
}
