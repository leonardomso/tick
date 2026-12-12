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
// body did it. The type of the object says that the step is one of a group. Call it
// only if trace.On.
func step(action string, t runner, state trace.State) {
	switch {
	case t != nil:
		trace.Step((*Group)(nil), action, state, trace.Name("t", t))
	case action == "TakeSlot", action == "Full":
		trace.Step((*Group)(nil), action, state, "worker")
	default:
		trace.Step((*Group)(nil), action, state)
	}
}

func stepReturn() {
	if trace.On {
		step("Return", nil, nil)
	}
}

// ended reports whether the context has ended. action is the name of the step in
// the model.
func (g *Group) ended(action string, t runner) bool {
	if !trace.On {
		return g.outcome.ctx.Err() != nil
	}
	done := trace.Order()
	defer done()
	ended := g.outcome.ctx.Err() != nil
	step(action, t, trace.State{stateEnded: ended})
	return ended
}

// endBody records how the body ended.
func (g *Group) endBody(err error) {
	if trace.On {
		end := g.ordered("BodyEnds", nil)
		defer end()
	}
	if err != nil {
		g.outcome.failBody(err)
	}
}

// settle records how t ended.
func (g *Group) settle(t runner, err error) {
	if trace.On {
		end := g.ordered("Settle", t)
		defer end()
	}
	if err != nil {
		g.outcome.fail(err)
	}
}

// ordered begins a step that can end the context. The returned function ends it.
func (g *Group) ordered(action string, t runner) func() {
	done := trace.Order()
	return func() {
		step(action, t, trace.State{stateEnded: g.outcome.ctx.Err() != nil})
		done()
	}
}

func (g *Group) setEnding() {
	if trace.On {
		done := trace.Order()
		defer done()
		defer step("Ending", nil, trace.State{"ending": true})
	}
	g.scheduler.ending.Store(true)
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
