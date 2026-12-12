package batch

import (
	"errors"
	"slices"

	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

// This file records the steps of models/batch. A normal build has nothing of it.

// step records a step, with the fields that it changed. b.mu is held.
func (b *Batcher[T, R]) step(action string) {
	if trace.On {
		trace.Step(b, action, b.state())
	}
}

// callerStep records a step of the ith caller of c, with the fields that it
// changed. b.mu is held.
func (b *Batcher[T, R]) callerStep(action string, c *batch[T, R], i int) {
	if trace.On {
		trace.Step(b, action, b.state(), c.caller(i))
	}
}

// traceClosed records a caller that came too late to be in a batch. b.mu is held.
func (b *Batcher[T, R]) traceClosed() {
	if trace.On {
		trace.Step(b, "Closed", b.state(), trace.Name("c", new(int)))
	}
}

// traceGiveUp records that the context of the ith caller of c has ended. Nothing
// else looks at that context, so this is the moment of its end in the model.
func (b *Batcher[T, R]) traceGiveUp(c *batch[T, R], i int) {
	if trace.On {
		trace.Step(b, "EndContext", nil, c.caller(i))
		trace.Step(b, "GiveUp", nil, c.caller(i))
	}
}

// traceTake records that a goroutine took c, with the items that f gets. b.mu is
// held.
func (b *Batcher[T, R]) traceTake(c *batch[T, R]) {
	if trace.On {
		trace.Step(b, "Take", trace.State{"sent": map[string]any{c.caller(0): c.kept(), "...": 0}, "running": b.running})
	}
}

// traceCheck records if c has no callers, or is dropped, or runs. It calls done.
func (b *Batcher[T, R]) traceCheck(done func(), c *batch[T, R], empty, dropped bool) {
	if trace.On {
		how := "run"
		switch {
		case empty:
			how = "empty"
		case dropped:
			how = "dropped"
		}
		trace.Step(b, "Check", nil, c.caller(0), how)
		done()
	}
}

// traceSettle records that f has ended for c, and calls done.
func (b *Batcher[T, R]) traceSettle(done func(), c *batch[T, R]) {
	if trace.On {
		trace.Step(b, "FunctionEnds", nil, c.caller(0), ending(c.err))
		trace.Step(b, "Settle", nil, c.caller(0), c.err != nil)
		done()
	}
}

// state has the fields of b under their names in the model. b.mu is held.
func (b *Batcher[T, R]) state() trace.State {
	current, ready := "none", make([]string, len(b.ready))
	if b.current != nil {
		current = b.current.caller(0)
	}
	for i, c := range b.ready {
		ready[i] = c.caller(0)
	}
	return trace.State{"closed": b.closed, "current": current, "due": b.due, "ready": ready, "running": b.running}
}

// caller is the name of the ith caller of c in the model. A batch has the name of
// its first caller.
func (c *batch[T, R]) caller(i int) string {
	type place struct {
		c *batch[T, R]
		i int
	}
	return trace.Name("c", place{c, i})
}

// kept has the names of the callers of c in the order of its items.
func (c *batch[T, R]) kept() []string {
	names := make([]string, len(c.items))
	for i := range c.position {
		if !slices.Contains(c.canceled, i) {
			names[c.position[i]] = c.caller(i)
		}
	}
	for i := range names {
		if c.position == nil {
			names[i] = c.caller(i)
		}
	}
	return names
}

// ending is the word of the model for the end of a function with err.
func ending(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, core.ErrGoexit):
		return "goexit"
	case errors.Is(err, ErrClosed):
		return "stopped"
	}
	return "failed"
}
