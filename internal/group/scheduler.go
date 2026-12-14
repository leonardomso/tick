package group

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/leonardomso/tick/internal/core"
)

// scheduler decides which task may run, and on which goroutine. It knows nothing
// about errors.
//
// Go gives each task a slot and puts it in ready. Workers take the tasks from there.
// They are started on demand and then reused, because a goroutine whose stack has
// already grown is cheaper than a new one.
//
// To wake a goroutine costs more than a tiny task. So no more workers are on their
// way to ready than there are CPUs, and only one if the last task was tiny. But if
// the workers come late, each ready task calls one; see core.Calls. When a worker
// takes a task and others remain, it calls the next worker before it runs its own
// task. So each ready task gets a worker, even if all the others never end.
type scheduler struct {
	limit   int
	start   func()                  // the code of a new worker, in one closure for all of them
	ended   context.CancelCauseFunc // called when s closes, if the owner waits for that, or for a scope
	workers sync.WaitGroup

	mu      sync.Mutex
	users   int       // the body, the tasks that have not ended, and those of Enter
	held    int       // slots that tasks hold
	ready   taskQueue // tasks that hold a slot and have no worker yet
	running runner    // the first of the tasks that workers have
	coming  int       // workers that will look at ready soon
	cpus    int32     // 0 if not known yet. An int32, so that a group needs less memory
	idle    int32     // workers that wait for wake
	calls   core.Calls
	over    atomic.Bool // closed, for a look without the lock
	tiny    bool        // the last task ended before a worker could come
	ending  bool        // the body has returned
	closed  bool        // users is 0, so nothing can come
	shut    bool        // the scope was closed, so no task can come
	waits   bool        // the owner waits until ended is called, or the group is that of a scope
	wake    sync.Cond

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
func (s *scheduler) open(limit int, start func(), ended context.CancelCauseFunc) {
	s.limit, s.start, s.ended, s.users = limit, start, ended, 1
	s.wake.L = &s.mu
	s.workers.Add(1) // left when s closes, so that Wait cannot race with Add
}

// enter makes s wait for one more leave. t is the task for it, or nil. It reports
// false if s has closed, or if t is a task and its scope has.
func (s *scheduler) enter(t runner) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.shut && t != nil {
		if s.shut {
			s.step("Late", t)
		}
		return false
	}
	s.users++
	s.step("Enter", t)
	return true
}

// leave ends what open or enter began. The last one closes s.
func (s *scheduler) leave(t runner) {
	s.mu.Lock()
	s.leaveLocked()
	s.step("Leave", t)
	release := s.mustRelease()
	s.mu.Unlock()
	if release {
		s.ended(nil)
	}
}

// leaveLocked ends what open or enter began. The last one closes s. Ask mustRelease
// after it.
func (s *scheduler) leaveLocked() {
	s.users--
	if s.users == 0 {
		s.closed = true
		s.over.Store(true)
		s.idle = 0
		s.wake.Broadcast()
		s.workers.Done()
	}
}

// end is the leave of the body, after it has returned. Few new tasks are then to be
// expected, so a worker ends instead of waiting for s to close. That saves a park
// and a wake.
//
// A scope has ending from the start, so that shut is true only for a scope. end reports
// whether the body was the last one. It does not call s.ended then.
func (s *scheduler) end() (last bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.shut = s.ending
	s.ending = true
	s.leaveLocked()
	s.step("Ending", nil)
	return s.closed
}

// unfinished is the look at s of a Drain whose context has ended. It returns the names of
// the tasks that still run. last is true if each task has ended, and only workers are on
// their way out: then s closes soon, and the Drain must wait for that.
func (s *scheduler) unfinished() (names []string, last bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	left := s.users
	for t := s.running; t != nil; t = t.place().next {
		if t.over() {
			left--
		} else {
			names = append(names, t.label())
		}
	}
	if left == 0 {
		return nil, true
	}
	s.step("DrainGivesUp", nil)
	return names, false
}

// mustRelease reports whether the caller has to call s.ended once the lock is free,
// because the owner waits for the end of s.
func (s *scheduler) mustRelease() bool { return s.closed && s.waits }

// isOpen reports whether s has not closed. If so, s calls s.ended when it closes.
func (s *scheduler) isOpen() bool {
	if s.over.Load() {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.waits = true
	return true
}

// Running returns the name of each task that a worker has.
func (s *scheduler) Running() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var names []string
	for t := s.running; t != nil; t = t.place().next {
		names = append(names, t.label())
	}
	return names
}

// answer is what submit did with a task.
type answer uint8

const (
	accepted answer = iota // a worker runs the task
	refused                // the context ended first; the caller still has to leave
	tooLate                // s has closed, or the scope
)

// submit gives t a slot, and waits for one if there is none.
func (s *scheduler) submit(ctx context.Context, t runner) answer {
	s.mu.Lock()
	if s.closed || s.shut {
		if s.shut {
			s.step("Late", t)
		}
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
	if s.coming >= s.ready.size || s.coming > 0 && (s.coming >= s.numCPU() || s.tiny && s.calls.Soon()) {
		return signal{}
	}
	if s.coming == 0 && s.tiny {
		s.calls.Called()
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
		s.cpus = int32(runtime.GOMAXPROCS(0)) //nolint:gosec // it is small
	}
	return int(s.cpus)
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

// next returns the next task of a worker, or zero if the worker must end. last is the
// task of the worker, which has ended. If it is zero, the worker is new.
//
// A worker that waited or came too late ends, because other workers were fast enough
// without it.
func (s *scheduler) next(last taken) taken {
	done, release := last.task != nil, false
	s.mu.Lock()
	var admitted *caller
	if done {
		admitted = s.release()
		if s.ready.head == nil {
			s.replace(last, taken{})
			last = taken{}
		}
		release = s.mustRelease()
	} else {
		s.coming--
		s.calls.Came()
	}
	if done && s.ready.head == nil && !s.ending && !s.closed {
		s.idle++
		s.step("Idle", nil)
		s.wake.Wait()
		done = false
		if !s.closed {
			s.coming--
			s.calls.Came()
		}
	}
	if s.ready.head == nil {
		s.stepQuit(done)
		s.mu.Unlock()
		if release {
			s.ended(nil)
		}
		return taken{}
	}
	t := s.ready.pop()
	s.replace(last, t)
	sig := s.call()
	sig.caller = admitted
	s.stepTake(t.task, done)
	s.mu.Unlock()
	s.send(sig)
	return t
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

// taken is a task that a worker has, with its place, which costs a call to find. A worker
// without a task has the zero value.
type taken struct {
	task runner
	at   *link
}

// replace puts t in the list of running tasks, in the place of old. Both can be zero. The
// list needs no memory of its own, and a worker changes it only once for each task.
func (s *scheduler) replace(old, t taken) {
	next, prev := s.running, (*link)(nil)
	if old.task != nil {
		next, prev = old.at.next, old.at.prev
		old.at.next, old.at.prev = nil, nil // the caller may keep old, but not the others
	}
	first := next
	if t.task != nil {
		t.at.next, t.at.prev = next, prev
		first = t.task
	}
	before := t.at
	if t.task == nil {
		before = prev
	}
	if next != nil {
		next.place().prev = before
	}
	if prev != nil {
		prev.next = first
	} else {
		s.running = first
	}
}

// link is the place of a task in ready, and then in the list of running tasks.
type link struct {
	next runner
	prev *link // only for a running task
}

func (l *link) place() *link { return l }

// over is false until the worker is done with the task. Only a groupTask says it earlier,
// because only its end is visible to others, through Wait.
func (*link) over() bool { return false }

func (q *taskQueue) push(t runner) {
	if q.head == nil {
		q.head = t
	} else {
		q.tail.place().next = t
	}
	q.tail = t
	q.size++
}

func (q *taskQueue) pop() taken {
	t := q.head
	q.size--
	p := t.place()
	q.head, p.next = p.next, nil
	if q.head == nil {
		q.tail = nil // do not keep the task
	}
	return taken{t, p}
}
