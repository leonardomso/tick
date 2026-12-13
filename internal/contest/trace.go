package contest

import (
	"context"
	"strconv"

	"github.com/leonardomso/tick/internal/trace"
)

// This file records the steps of models/race and models/hedge. A normal build has
// nothing of it.

// traceCaller stands for the caller in a step that belongs to no copy.
const traceCaller = -1

// trace records a step of copy i. c.mu is held, except for the step "Report".
func (c *Contest[T]) trace(action string, i int) {
	if !trace.On {
		return
	}
	var state trace.State
	if action != "Report" {
		state = trace.State{"live": c.copies(), "closed": c.closed}
	}
	if i == traceCaller {
		trace.Step(c, action, state)
	} else {
		trace.Step(c, action, state, i)
	}
}

// traceEnd records that the function of copy i has ended with err. cut says that the
// parent had ended before, and traceEnd returns it. It calls done, which comes from
// [trace.Order].
func (c *Contest[T]) traceEnd(done func(), i int, err error, loud, cut bool) bool {
	if trace.On {
		out := "error"
		switch {
		case err == nil:
			out = "ok"
		case loud:
			out = "panic"
		}
		trace.Step(c, "End", trace.State{
			"copy": trace.State{strconv.Itoa(i): trace.State{"early": !cut, "...": 0}, "...": 0},
		}, i, out)
		done()
	}
	return cut
}

type copyKey struct{}

// traceContext returns the context of copy i, from which [CopyOf] can tell the number.
func (c *Contest[T]) traceContext(i int) context.Context {
	if trace.On { // copy i+1 can call f first, so a test cannot count the calls
		return context.WithValue(c.ctx, copyKey{}, i)
	}
	return c.ctx
}

// CopyOf returns the number of the copy that has ctx. It works only with the build
// tag ticktrace.
func CopyOf(ctx context.Context) int {
	i, _ := ctx.Value(copyKey{}).(int)
	return i
}
