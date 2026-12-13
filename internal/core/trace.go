package core

import (
	"context"

	"github.com/leonardomso/tick/internal/trace"
)

// This file records the steps of Drain and Gate, for models/pool, models/batch and
// models/gate. A normal build has nothing of it.

// step records a step of the call of Shutdown that got ctx.
func (d *Drain) step(action string, ctx context.Context) { //nolint:revive // the action is first in each step
	if trace.On {
		trace.Step(d, action, nil, trace.Name("s", ctx))
	}
}

// traceReturn records that the call of Shutdown that got ctx returns.
func (d *Drain) traceReturn(ctx context.Context, cut bool) {
	if trace.On {
		trace.Step(d, "Return", nil, trace.Name("s", ctx), cut)
	}
}

const gateUsers = "users" // the variable of models/gate

// traceEnter records that a user came when there were n others, and calls done.
func (g *Gate) traceEnter(done func(), n int64) {
	if trace.On {
		if n == 0 {
			trace.Step(g, "Refuse", trace.State{gateUsers: 0})
		} else {
			trace.Step(g, "Enter", trace.State{gateUsers: n + 1})
		}
		done()
	}
}

// traceLeave records that a user left, and that n others remain, and calls done.
func (g *Gate) traceLeave(done func(), n int64) {
	if trace.On {
		trace.Step(g, "Leave", trace.State{gateUsers: n})
		done()
	}
}

// step records a step of models/lost.
func (l *lostError) step(action string) {
	if trace.On {
		trace.Step(l, action, nil)
	}
}

// stepLook records that a reader has the error of the task, and has not marked it yet. A
// test can hold the reader here, where Go can also stop its goroutine.
func (l *lostError) stepLook() {
	if trace.On {
		l.step("Look")
		trace.Pause()
	}
}

// stepCollect records that the garbage collector found the task, and if somebody had read
// its error.
func (l *lostError) stepCollect(read bool) {
	if trace.On {
		trace.Step(l, "Collect", nil, read)
	}
}

// IsLost reports whether a step belongs to models/lost. object is that of the step. A test
// of another model takes such steps out.
func IsLost(object any) bool {
	_, ok := object.(*lostError)
	return ok
}
