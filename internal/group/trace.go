package group

import "github.com/leonardomso/tick/internal/trace"

const stateEnded = "ended" // a variable of models/group

// record records a step of models/group. t is its task. If t is nil, a worker or the
// body did it. The type of the object says that the step is one of a group. Call it
// only if trace.On.
func record(action string, t runner, state trace.State, params ...any) {
	if t != nil {
		params = append([]any{trace.Name("t", t)}, params...)
	}
	trace.Step((*Group)(nil), action, state, params...)
}

// step records a step of the scheduler. Call it at the end of the step, under the
// lock.
func (s *scheduler) step(action string, t runner) {
	if trace.On {
		record(action, t, s.state())
	}
}

// stepTake records that a worker got t. done says if it had a task before.
func (s *scheduler) stepTake(t runner, done bool) {
	if trace.On {
		record("Take", t, s.state(), done)
	}
}

func (s *scheduler) stepQuit(done bool) {
	if trace.On {
		record("Quit", nil, s.state(), done)
	}
}

// stepGiveUp records that a caller left. The end of the context is a step before it.
func stepGiveUp(t runner) {
	if trace.On {
		done := trace.Order()
		defer done()
		record("GiveUp", t, nil)
	}
}

// stepReturn records that the owner stops waiting. The last one that leaves wakes the owner
// before it records its own step, but under the lock. So this waits for the lock.
func (s *scheduler) stepReturn() {
	if trace.On {
		s.mu.Lock()
		defer s.mu.Unlock()
		record("Return", nil, nil)
	}
}

// state is what the model knows about s. Once s has closed, the workers that still
// wait count as gone here, but not in the model.
func (s *scheduler) state() trace.State {
	state := trace.State{"held": s.held, "users": s.users, "ending": s.ending, "shut": s.shut, "closed": s.closed}
	if !s.closed {
		state["coming"], state["idle"] = s.coming, s.idle
	}
	return state
}

// stepOutside records a step that is not under the lock of the scheduler.
func stepOutside(action string, params ...any) {
	if trace.On {
		record(action, nil, nil, params...)
	}
}

// release ends the context after the last task. A call of Go from outside of a scope can
// see that, so it is a step.
func (g *Group) release(cause error) {
	if trace.On && g.scope {
		done := trace.Order()
		defer done()
		record("Cancel", nil, nil)
	}
	g.outcome.cancel(cause)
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
	record(action, t, trace.State{stateEnded: ended})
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

// settle records how t ended. It returns what nobody may read; see outcome.fail.
func (g *Group) settle(t runner, err error) (lost []error) {
	if trace.On {
		end := g.ordered("Settle", t)
		defer end()
	}
	if err != nil {
		return g.outcome.fail(err)
	}
	return nil
}

// ordered begins a step that can end the context. The returned function ends it.
func (g *Group) ordered(action string, t runner) func() {
	done := trace.Order()
	return func() {
		record(action, t, trace.State{stateEnded: g.outcome.ctx.Err() != nil})
		done()
	}
}
