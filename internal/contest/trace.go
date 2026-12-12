package contest

import (
	"strconv"

	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

// This file records the steps of models/race. A normal build calls none of it.

// traceEnd records that the function of copy i has ended with err, and whether
// the parent had ended before.
func (c *Contest[T]) traceEnd(i int, err error, cut bool) {
	out := "error"
	switch {
	case err == nil:
		out = "ok"
	case core.Panicked(c.parent, err):
		out = "panic"
	}
	trace.Step(c, "End", trace.State{
		"copy": trace.State{strconv.Itoa(i): trace.State{"early": !cut, "...": 0}, "...": 0},
	}, i, out)
}
