package group

import (
	"context"
	"runtime"
	"sync"
)

// scheduler decides which task may run, and on which goroutine. It knows nothing
// about errors.
//
// Go gives each task a slot and puts it in ready. Workers take the tasks from there.
// They are started on demand and then reused, because a goroutine whose stack has
// already grown is cheaper than a new one.
//
// To wake a goroutine costs more than a tiny task. So no more workers are on their
// way to ready than there are CPUs, and only one if the last task was tiny. When a
// worker takes a task and others remain, it calls the next worker before it runs its
// own task. So each ready task gets a worker, even if all the others never end.
type scheduler struct {
	limit   int
	start   func() // the code of a new worker, in one closure for all of them
	workers sync.WaitGroup

	mu     sync.Mutex
	users  int       // the body, the tasks that have not ended, and those of Enter
	held   int       // slots that tasks hold
	ready  taskQueue // tasks that hold a slot and have no worker yet
	coming int       // workers that will look at ready soon
	tiny   bool      // the last task ended before a worker could come
	cpus   int       // 0 if not known yet
	idle   int       // workers that wait for wake
	wake   sync.Cond
	ending bool // the body has returned
	closed bool // users is 0, so nothing can come

	yielding    int     // calls of Go that let the workers run first
	first, last *caller // calls of Go that wait for a slot
	spare       *caller // to use again
}

// caller is a call of Go that waits for a slot.
type caller struct {
	task     runner
	admitted chan struct{} // has room for the one value that is sent
	left     bool          // the context ended first
	next     *caller
}

// signal says which goroutines to wake once the lock is free.
type signal struct {
	caller *caller
	worker bool // start a worker
	idle   bool // wake one that waits
}

// open lets the body in.
func (s *scheduler) open(limit int, start func()) {
	s.limit, s.start, s.users = limit, start, 1
	s.wake.L = &s.mu
	s.workers.Add(1) // left when s closes, so that Wait cannot race with Add
}

// enter makes s wait for one more leave. t is the task for it, or nil. It reports
// false if s has closed.
func (s *scheduler) enter(t runner) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.users++
	s.step("Enter", t)
	return true
}

// leave ends what open or enter began. The last one closes s.
func (s *scheduler) leave(t runner) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.leaveLocked()
	s.step("Leave", t)
}

func (s *scheduler) leaveLocked() {
	s.users--
	if s.users == 0 {
		s.closed = true
		s.idle = 0
		s.wake.Broadcast()
		s.workers.Done()
	}
}

// end is the leave of the body, after it has returned. Few new tasks are then to be
// expected, so a worker ends instead of waiting for s to close. That saves a park
// and a wake.
func (s *scheduler) end() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ending = true
	s.leaveLocked()
	s.step("Ending", nil)
}

// answer is what submit did with a task.
type answer uint8

const (
	accepted answer = iota // a worker runs the task
	refused                // the context ended first; the caller still has to leave
	tooLate                // s has closed
)

// submit gives t a slot, and waits for one if there is none.
func (s *scheduler) submit(ctx context.Context, t runner) answer {
	s.mu.Lock()
	if s.held == s.limit {
		// Tasks are often tiny. To let a worker end them costs less than to wait.
		s.yielding++
		s.mu.Unlock()
		runtime.Gosched()
		s.mu.Lock()
		s.yielding--
	}
	if s.closed {
		s.mu.Unlock()
		return tooLate
	}
	s.users++
	if s.held < s.limit {
		sig := s.admit(t)
		s.step("Admit", t)
		s.mu.Unlock()
		s.send(sig)
		return accepted
	}
	c := s.wait(t)
	s.step("Wait", t)
	s.mu.Unlock()
	select {
	case <-c.admitted:
	case <-ctx.Done():
		if s.giveUp(c) {
			return refused
		}
		<-c.admitted
	}
	s.mu.Lock()
	s.step("Resume", t)
	c.next, s.spare = s.spare, c
	s.mu.Unlock()
	return accepted
}

// admit gives t a slot and a place in ready.
func (s *scheduler) admit(t runner) signal {
	s.held++
	s.ready.push(t)
	return s.call()
}

// call finds a worker for the tasks in ready, if not enough are coming.
func (s *scheduler) call() signal {
	if s.coming >= s.ready.size || s.coming > 0 && (s.tiny || s.coming >= s.numCPU()) {
		return signal{}
	}
	s.coming++
	if s.idle > 0 {
		s.idle--
		return signal{idle: true}
	}
	s.workers.Add(1)
	return signal{worker: true}
}

func (s *scheduler) numCPU() int {
	if s.cpus == 0 {
		s.cpus = runtime.GOMAXPROCS(0)
	}
	return s.cpus
}

// send wakes without the lock, which the other goroutine needs first.
func (s *scheduler) send(sig signal) {
	if sig.worker {
		go s.start()
	}
	if sig.idle {
		s.wake.Signal()
	}
	if sig.caller != nil {
		sig.caller.admitted <- struct{}{}
		// The caller is now next on this CPU. A long task here would keep it from
		// giving more work to the other ones.
		runtime.Gosched()
	}
}

// wait puts t in the queue of callers.
func (s *scheduler) wait(t runner) *caller {
	c := s.spare
	if c == nil {
		c = &caller{admitted: make(chan struct{}, 1)}
	} else {
		s.spare, c.next = c.next, nil
	}
	c.task = t
	if s.first == nil {
		s.first = c
	} else {
		s.last.next = c
	}
	s.last = c
	return c
}

// giveUp reports whether c left the queue before it got a slot. nextCaller takes it
// out later.
func (s *scheduler) giveUp(c *caller) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c.task == nil {
		return false
	}
	stepGiveUp(c.task)
	c.left = true
	return true
}

// nextCaller takes the first caller that still waits out of the queue, or returns
// nil.
func (s *scheduler) nextCaller() *caller {
	for s.first != nil {
		c := s.first
		s.first, c.next = c.next, nil
		if !c.left {
			return c
		}
	}
	return nil
}

// next returns the next task of a worker, or nil if the worker must end. done says
// that the task of the worker has ended. If not, the worker is new.
//
// A worker that waited or came too late ends, because other workers were fast enough
// without it.
func (s *scheduler) next(done bool) runner { //nolint:ireturn // a task has any result type
	s.mu.Lock()
	var admitted *caller
	if done {
		admitted = s.release()
	} else {
		s.coming--
	}
	if done && s.ready.head == nil && !s.ending && !s.closed {
		s.idle++
		s.step("Idle", nil)
		s.wake.Wait()
		done = false
		if !s.closed {
			s.coming--
		}
	}
	if s.ready.head == nil {
		s.stepQuit(done)
		s.mu.Unlock()
		return nil
	}
	t := s.ready.pop()
	sig := s.call()
	sig.caller = admitted
	s.stepTake(t, done)
	dry := done && s.yielding > 0 && s.runsDry()
	s.mu.Unlock()
	s.send(sig)
	if dry {
		runtime.Gosched()
	}
	return t
}

// runsDry reports whether a worker must let a caller of Go give more work before it runs
// its own task. If not, the workers could end all the tasks in ready while that caller
// waits for a CPU, and then have nothing to do.
func (s *scheduler) runsDry() bool {
	if s.ready.head == nil && !s.tiny {
		return true
	}
	// If each CPU has a task, no new worker can come. So tiny can be wrong. With more
	// callers, another one gives work in the meantime.
	cpus := s.numCPU()
	return cpus > 1 && s.yielding == 1 && s.first == nil && s.ready.size < cpus && s.held-s.ready.size >= cpus
}

// release gives back the slot of a task that has ended. The first caller that waits
// gets it.
func (s *scheduler) release() *caller {
	s.tiny = s.coming > 0
	s.held--
	c := s.nextCaller()
	if c != nil {
		s.held++
		s.ready.push(c.task)
		c.task = nil
	}
	s.leaveLocked()
	return c
}

// taskQueue is a list that needs no memory of its own.
type taskQueue struct {
	head, tail runner
	size       int
}

// link is the place of a task in a taskQueue.
type link struct{ next runner }

func (l *link) place() *link { return l }

func (q *taskQueue) push(t runner) {
	if q.head == nil {
		q.head = t
	} else {
		q.tail.place().next = t
	}
	q.tail = t
	q.size++
}

func (q *taskQueue) pop() runner { //nolint:ireturn // a task has any result type
	t := q.head
	q.size--
	p := t.place()
	q.head, p.next = p.next, nil
	if q.head == nil {
		q.tail = nil // do not keep the task
	}
	return t
}
