package pool

import (
	"context"
	"errors"

	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

// This file records the steps of models/pool. A normal build has nothing of it.

// Each task of a test needs a context of its own, because that one has the name of the
// task in the log. The test chooses the name.

func (t *poolTask[T]) context() context.Context { return t.ctx }

func name(t job) string {
	if k, ok := t.(*keyed); ok {
		t = k.task
	}
	return trace.Name("other", t.(interface{ context() context.Context }).context()) //nolint:forcetypeassert // each job has it
}

// look records what the caller of t saw when it looked at its context, and returns it.
// done comes from [trace.Order], and look calls it.
func look(s *scheduler, done func(), t job, ok bool) bool {
	if trace.On {
		trace.Step(s, "CheckCaller", nil, name(t), ok)
		done()
	}
	return ok
}

// counts are the variables of the model that the scheduler has as numbers.
func (s *scheduler) counts() trace.State {
	return trace.State{"idle": s.idle, "coming": s.coming, "leaving": s.leaving, "resting": s.rested()}
}

// stepSubmit records what submit did with t, and if it called a worker.
func (s *scheduler) stepSubmit(t job, how string, call bool) {
	if trace.On {
		trace.Step(s, "Submit", s.counts(), name(t), how, call)
	}
}

// stepAnswer records that the caller of t knows that the pool has closed.
func (s *scheduler) stepAnswer(t job) {
	if trace.On {
		trace.Step(s, "Answer", nil, name(t))
	}
}

// stepGiveUp records that the caller of t stops waiting. The order puts it after the
// step that is the reason.
func (s *scheduler) stepGiveUp(t job) {
	if trace.On {
		done := trace.Order()
		defer done()
		trace.Step(s, "GiveUp", nil, name(t))
	}
}

// stepNext records what w got, which caller got an answer, and if w called a worker.
func (s *scheduler) stepNext(w *poolWorker, got string, t job, admitted *caller, call bool) {
	if trace.On {
		who := "nobody"
		if admitted != nil {
			who = name(admitted.task)
		}
		if t != nil {
			got = name(t)
		}
		trace.Step(s, "Next1", s.counts(), w.number, got, who, call)
	}
}

// stepDrop records that t left the queue because its context ended, which caller got an
// answer, and if a worker was called. The order puts it after the end of the context.
func (s *scheduler) stepDrop(t job, admitted *caller, call bool) {
	if trace.On {
		done := trace.Order()
		defer done()
		who := "nobody"
		if admitted != nil {
			who = name(admitted.task)
		}
		trace.Step(s, "Drop", s.counts(), name(t), who, call)
	}
}

// stepDropEnds records that a task that left the queue gets its result.
func (t *poolTask[T]) stepDropEnds(p *Pool) {
	if trace.On {
		trace.Step(p, "DropEnds", nil, name(t))
	}
}

// stepStopOthers records the stop of each worker that does not exist. The model has all
// of them from the start, and such a worker has no task. exist is the number of the others.
func (p *Pool) stepStopOthers(exist int) {
	if trace.On {
		for n := exist; n < p.tasks.limit; n++ {
			trace.Step(p, "Stop", nil, n+1)
		}
	}
}

// stepSweep records that n workers that sleep must end.
func (s *scheduler) stepSweep(n int) {
	if trace.On {
		trace.Step(s, "Sweep", s.counts(), n)
	}
}

func (s *scheduler) stepClose() {
	if trace.On {
		trace.Step(s, "Close", s.counts())
	}
}

// stepGone records that a goroutine ends.
func (w *poolWorker) stepGone() {
	if trace.On {
		trace.Step(w.pool, "Gone", nil)
	}
}

// step records a step of w.
func (w *poolWorker) step(action string) {
	if trace.On {
		trace.Step(w.pool, action, nil, w.number)
	}
}

// look records a step in which w looked at something, and returns what it saw.
// done comes from [trace.Order], and look calls it.
func (w *poolWorker) look(done func(), action string, ok bool) bool {
	if trace.On {
		trace.Step(w.pool, action, nil, w.number, ok)
		done()
	}
	return ok
}

// functionEnds records that the function of the task of w has ended with err.
func (w *poolWorker) functionEnds(err error) {
	if trace.On {
		trace.Step(w.pool, "FunctionEnds", nil, w.number, ending(err))
	}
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
