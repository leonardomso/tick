package pool

import (
	"errors"

	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

// This file records the steps of models/pool. A normal build has nothing of it.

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
