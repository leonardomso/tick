package pool

import (
	"context"
	"errors"

	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

// This file records the steps of models/pool. A normal build has nothing of it.

// step records a step of the pool itself.
func (p *Pool) step(action string) {
	if trace.On {
		trace.Step(p, action, nil)
	}
}

// caller is one call of [Pool.Go] or [Pool.TryGo] in the model.
type caller struct {
	pool *Pool
	name string
}

// caller returns the one who brings t. The model has a set of names for each kind
// of task.
func (p *Pool) caller(ctx context.Context, t job, wait bool) caller {
	if !trace.On {
		return caller{}
	}
	kind := "try"
	if wait {
		kind = "go"
	}
	if ctx.Done() != nil {
		return caller{p, trace.Name(kind+"Ctx", ctx)} // a test that ends ctx knows this name
	}
	return caller{p, trace.Name(kind, t)}
}

// look records a step in which the caller looked at something, and returns what it
// saw. done comes from [trace.Order], and look calls it.
func (c caller) look(done func(), action string, ok bool) bool {
	if trace.On {
		trace.Step(c.pool, action, nil, c.name, ok)
		done()
	}
	return ok
}

// send records if the caller found room in the queue, and returns that.
func (c caller) send(done func(), sent bool) bool {
	if trace.On {
		trace.Step(c.pool, map[bool]string{true: "Send", false: "Full"}[sent], nil, c.name)
		done()
	}
	return sent
}

// giveUp records that the caller stops waiting. The order puts it after the step
// that is the reason.
func (c caller) giveUp() {
	if trace.On {
		done := trace.Order()
		defer done()
		trace.Step(c.pool, "GiveUp", nil, c.name)
	}
}

// step records a step of w.
func (w *poolWorker) step(action string) {
	if trace.On {
		trace.Step(w.pool, action, nil, w.number())
	}
}

// look records a step in which w looked at something, and returns what it saw.
// done comes from [trace.Order], and look calls it.
func (w *poolWorker) look(done func(), action string, ok bool) bool {
	if trace.On {
		trace.Step(w.pool, action, nil, w.number(), ok)
		done()
	}
	return ok
}

// functionEnds records that the function of the task of w has ended with err.
func (w *poolWorker) functionEnds(err error) {
	if trace.On {
		trace.Step(w.pool, "FunctionEnds", nil, w.number(), ending(err))
	}
}

// number is the worker in the model, from 1.
func (w *poolWorker) number() int {
	for i := range w.pool.workers {
		if w == &w.pool.workers[i] {
			return i + 1
		}
	}
	return 0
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
