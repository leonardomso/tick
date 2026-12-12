package group

import (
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
	h := hold(recorded)
	h.walk(err, true)
	if h.refusal {
		return h.rest(), true
	}
	if h.found == len(recorded) {
		return nil, false
	}
	// Some errors do not show what they hold, and only have a method Is.
	return slices.DeleteFunc(h.rest(), func(e error) bool {
		if !isKey(e) {
			return false // errors.Is would panic
		}
		if h.places[h.find(e)].met {
			_, panicked := core.AsPanic(e)
			return panicked
		}
		return slices.ContainsFunc(h.matchers, func(m matcher) bool { return m.Is(e) })
	}), false
}

// matcher is an error that decides itself what it matches.
type matcher interface{ Is(target error) bool }

// held walks over errors and all that they wrap, and finds the recorded ones.
//
// A body can join the errors of many thousand tasks. So held finds an error in a
// map. It compares one by one if there are only a few, and for errors that cannot be
// the key of a map.
type held struct {
	recorded []error
	places   []place       // one for each recorded error
	index    map[error]int // the first of the recorded errors that are equal; nil for only a few
	others   []int         // the same, for those that are not in index
	found    int           // number of places that are gone
	matchers []matcher     // what walk visited that has a method Is
	refusal  bool
}

// place is the state of one recorded error. met, left and last are only in the first
// one of those that are equal.
type place struct {
	gone bool // walk found it
	next int  // the next one that is equal, or -1
	met  bool // walk visited an equal error
	left int  // the first one that is not gone, or -1
	last int
}

// few is the number of errors up to which a map is slower than a search.
const few = 16

func hold(recorded []error) *held {
	n := len(recorded)
	h := &held{recorded: recorded, places: make([]place, n)}
	if n > few {
		h.index = make(map[error]int, n)
	} else {
		h.others = make([]int, 0, n)
	}
	for i, e := range recorded {
		h.places[i] = place{next: -1, left: i, last: i}
		switch first := h.find(e); {
		case first >= 0:
			h.places[h.places[first].last].next = i
			h.places[first].last = i
		case h.index != nil && isKey(e):
			h.index[e] = i
		default:
			h.others = append(h.others, i)
		}
	}
	return h
}

// find returns the first recorded error that is the same as err, or -1.
func (h *held) find(err error) int {
	if h.index != nil && isKey(err) {
		if i, ok := h.index[err]; ok {
			return i
		}
		return -1
	}
	for _, i := range h.others {
		if same(err, h.recorded[i]) {
			return i
		}
	}
	return -1
}

// rest returns the recorded errors that were not found.
func (h *held) rest() []error {
	rest := make([]error, 0, len(h.recorded)-h.found)
	for i, e := range h.recorded {
		if !h.places[i].gone {
			rest = append(rest, e)
		}
	}
	return rest
}

// holds reports whether err holds a recorded error that was not found before.
func (h *held) holds(err error) bool {
	before := h.found
	h.walk(err, true)
	return h.found > before
}

// walk visits err. count is false inside an error that was found: what a failure
// wraps is a part of that failure, and not another one.
func (h *held) walk(err error, count bool) {
	if m, ok := err.(matcher); ok {
		h.matchers = append(h.matchers, m)
	}
	if h.take(err, count) {
		count = false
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

// take finds one recorded error that is the same as err. If count is false, it only
// remembers that walk met err.
func (h *held) take(err error, count bool) bool {
	i := h.find(err)
	if i < 0 {
		return false
	}
	first := &h.places[i]
	first.met = true
	if !count || first.left < 0 {
		return false
	}
	p := &h.places[first.left]
	p.gone, first.left = true, p.next
	h.found++
	return true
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
	if isKey(b) {
		return a == b //nolint:errorlint,err113 // held walks over the errors itself
	}
	return reflect.DeepEqual(a, b) //nolint:govet // == would panic
}

// isKey reports whether err can be compared with ==, and be the key of a map. An
// error that holds a slice or a map cannot.
func isKey(err error) bool {
	// Most errors are pointers. The method Comparable allocates.
	return reflect.TypeOf(err).Kind() == reflect.Pointer || reflect.ValueOf(err).Comparable()
}
