package group

import (
	"sync"
	"sync/atomic"

	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

// scheduler decides which task may run, and on which goroutine. It knows nothing
// about errors.
type scheduler struct {
	limit int64

	// Workers are started on demand, up to limit, and then reused: a goroutine
	// whose stack has already grown is cheaper than a new one. An unbuffered
	// channel makes Go block while every worker is busy.
	tasks   chan runner
	started atomic.Int64 // workers that hold a slot
	blocked atomic.Int64 // calls of Go that wait for a slot
	ending  atomic.Bool  // the body has returned
	workers sync.WaitGroup
	gate    core.Gate // closes tasks
}

// runner is a groupTask of any result type, or a helperTask.
type runner interface {
	run(g *Group)
	refuse(g *Group) // instead of run, if the context ended first
}

// open lets the body in.
func (s *scheduler) open(limit int) {
	s.limit = int64(limit)
	s.tasks = make(chan runner)
	s.gate.Open()
	s.workers.Add(1) // left when tasks is closed, so that Wait cannot race with Add
}

// leave closes the scheduler once the body and all tasks are done. Nobody can send
// on tasks at that point, because every sender has entered the gate.
func (s *scheduler) leave() {
	if s.gate.Leave() {
		close(s.tasks)
		s.workers.Done()
	}
}

// submit hands t to a worker. It reports false if the context ended first.
func (g *Group) submit(t runner) bool {
	if g.ended("Look", t) {
		return false
	}
	s := &g.scheduler
	if s.pass(t) {
		return true
	}
	if s.takeSlot(t) {
		g.startWorker(t)
		return true
	}
	// A worker that ends gives up its slot and then looks at blocked; this does
	// the same in the other order. One of the two always sees the other.
	s.addBlocked("Block", t, 1)
	defer s.addBlocked("Unblock", t, -1)
	if s.takeSlot(t) {
		g.startWorker(t)
		return true
	}
	select {
	case s.tasks <- t:
		return true
	case <-g.outcome.ctx.Done():
		return false
	}
}

// pass hands t to an idle worker, if there is one.
func (s *scheduler) pass(t runner) bool {
	if trace.On {
		done := trace.Order()
		defer done()
	}
	select {
	case s.tasks <- t:
		if trace.On {
			step("Pass", t, nil)
		}
		return true
	default:
		if trace.On {
			step("NoWorker", t, nil)
		}
		return false
	}
}

// takeSlot takes a slot for t, or for a worker that ends if t is nil.
func (s *scheduler) takeSlot(t runner) bool {
	if trace.On {
		done := trace.Order()
		defer done()
	}
	for n := s.started.Load(); n < s.limit; n = s.started.Load() {
		if s.started.CompareAndSwap(n, n+1) {
			if trace.On {
				step("TakeSlot", t, trace.State{stateStarted: n + 1})
			}
			return true
		}
	}
	if trace.On {
		step("Full", t, trace.State{stateStarted: s.limit})
	}
	return false
}

func (s *scheduler) addBlocked(action string, t runner, n int64) {
	if trace.On {
		done := trace.Order()
		defer done()
	}
	n = s.blocked.Add(n)
	if trace.On {
		step(action, t, trace.State{stateBlocked: n})
	}
}

func (g *Group) startWorker(t runner) {
	g.scheduler.workers.Add(1)
	go core.Keep((*groupWorker)(g), t)
}

// groupWorker is a goroutine of a Group.
type groupWorker Group

// Work runs tasks until the group closes the channel. Once f has returned, few
// new tasks are to be expected, so a worker then ends instead of waiting for
// the close. That saves a park and a wake for each worker.
func (w *groupWorker) Work(first runner) {
	g := (*Group)(w)
	s := &g.scheduler
	if trace.On && first == nil {
		step("Respawn", nil, nil)
	}
	for t, ok := first, true; ok; t, ok = <-s.tasks {
		if t != nil {
			t.run(g)
		}
		if s.giveUpSlot() && (!s.hasBlocked() || !s.takeSlot(nil)) {
			return
		}
	}
	if trace.On {
		step("Closed", nil, nil)
	}
}

// Ended lets Run return.
func (w *groupWorker) Ended() {
	if trace.On {
		done := trace.Order()
		defer done()
		step("Ended", nil, nil)
	}
	w.scheduler.workers.Done()
}

// giveUpSlot gives the slot of a worker back if f has returned.
func (s *scheduler) giveUpSlot() bool {
	if trace.On {
		done := trace.Order()
		defer done()
	}
	ending := s.ending.Load()
	if ending {
		s.started.Add(-1)
	}
	if trace.On {
		step("Check", nil, trace.State{"ending": ending, stateStarted: s.started.Load()})
	}
	return ending
}

func (s *scheduler) hasBlocked() bool {
	if trace.On {
		done := trace.Order()
		defer done()
	}
	n := s.blocked.Load()
	if trace.On {
		step("Peek", nil, trace.State{stateBlocked: n})
	}
	return n > 0
}
