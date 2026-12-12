package group

import (
	"sync/atomic"

	"github.com/leonardomso/tick/internal/trace"
)

// The names of variables in models/group.
const (
	stateEnded   = "ended"
	stateStarted = "started"
	stateBlocked = "blocked"
)

// step records a step of models/group. t is its task. If t is nil, a worker or the
// body did it. Call it only if trace.On.
func (g *Group) step(action string, t runner, state trace.State) {
	switch {
	case t != nil:
		trace.Step(g, action, state, trace.Name("t", t))
	case action == "TakeSlot", action == "Full":
		trace.Step(g, action, state, "worker")
	default:
		trace.Step(g, action, state)
	}
}

// traceTake takes an item of a Map and records that as a step of models/map. first
// is true for the first item of a worker. In a trace, next stands for the Map.
func traceTake(next *atomic.Int64, first bool) int {
	done := trace.Order()
	defer done()
	n := next.Add(1)
	trace.Step(next, "Take", trace.State{"next": n}, first)
	return int(n) - 1
}
