package pool

import (
	"context"
	"runtime"
	"sync"

	"github.com/leonardomso/tick/internal/core"
)

// scheduler gives tasks to the workers. It knows nothing about results.
//
// A task that is accepted waits in ready. It needs a place in the queue only if no
// worker is free for it. A caller without a place waits in callers.
//
// To wake a goroutine costs more than a tiny task. So no more workers are on their
// way to ready than there are CPUs, and only one if the last task was tiny. When a
// worker takes a task and others remain, it calls the next worker before it runs its
// own task. So each ready task gets a worker, even if all the others never end.
type scheduler struct {
	queue int // the places

	mu      sync.Mutex
	ready   ring
	callers callerList
	closed  bool

	free   int // workers without a task
	idle   int // those of them that wait for wake
	coming int // those of them that will look at ready soon
	cpus   int
	tiny   bool // the last task ended before a worker could come
	wake   sync.Cond
}

// job is a poolTask of any result type.
type job interface {
	run(p *Pool, w *poolWorker)
}

// open starts with all workers on their way.
func (s *scheduler) open(workers, queue int) {
	s.queue, s.free, s.coming = queue, workers, workers
	s.cpus = runtime.GOMAXPROCS(0)
	s.wake.L = &s.mu
}

// lock lets the owner of the lock run, and goes to sleep only if that does not help.
// The lock is held for a shorter time than it takes to wake a goroutine.
func (s *scheduler) lock() {
	for range 12 {
		if s.mu.TryLock() {
			return
		}
		runtime.Gosched()
	}
	s.mu.Lock()
}

// waiting is the number of places that are taken.
func (s *scheduler) waiting() int { return max(0, s.ready.size-s.free) }

// fits reports whether there is a free worker or a place for one more task.
func (s *scheduler) fits() bool { return s.ready.size-s.free < s.queue }

// submit accepts t or returns the reason why not. Without wait, this reason can be
// ErrFull.
func (s *scheduler) submit(ctx context.Context, t job, wait bool) error {
	var end <-chan struct{}
	s.lock()
	if wait && !s.fits() && !s.closed {
		s.mu.Unlock()
		end = ctx.Done()  // code of the user, so without the lock
		runtime.Gosched() // tasks are often tiny, and then this costs less than to wait
		s.lock()
	}
	switch {
	case s.closed:
		s.mu.Unlock()
		return ErrClosed
	case s.fits():
		s.ready.push(t)
		call := s.call()
		s.mu.Unlock()
		if call {
			s.wake.Signal()
		}
		return nil
	case !wait:
		s.mu.Unlock()
		return ErrFull
	}
	c := s.callers.push(t)
	s.mu.Unlock()
	select {
	case <-c.answered:
	case <-end:
		if s.giveUp(c) {
			return core.Canceled(ctx)
		}
		<-c.answered
	}
	if c.refused {
		return ErrClosed
	}
	return nil
}

// giveUp reports whether c left before it got an answer.
func (s *scheduler) giveUp(c *caller) bool {
	s.lock()
	defer s.mu.Unlock()
	if c.task == nil {
		return false
	}
	s.callers.remove(c)
	return true
}

// call reports whether to wake a worker for the tasks in ready.
func (s *scheduler) call() bool {
	if s.idle == 0 || s.coming >= s.ready.size || s.coming > 0 && (s.tiny || s.coming >= s.cpus) {
		return false
	}
	s.idle--
	s.coming++
	return true
}

// next ends the task that w had, and returns its next one. It returns nil if w must
// end.
func (s *scheduler) next(w *poolWorker) job { //nolint:ireturn // a task has any result type
	s.lock()
	var admitted *caller
	if w.busy {
		w.busy = false
		s.tiny = s.coming > 0
		s.free++
		admitted = s.admit()
	} else {
		s.coming--
	}
	for s.ready.size == 0 {
		if s.closed {
			s.mu.Unlock()
			return nil
		}
		s.idle++
		s.wake.Wait()
		s.coming--
	}
	t := s.ready.pop()
	s.free--
	w.busy = true
	call := s.call()
	s.mu.Unlock()
	if call {
		s.wake.Signal()
	}
	if admitted != nil {
		admitted.answered <- struct{}{}
	}
	return t
}

// admit accepts the task of the first caller. One worker that becomes free makes
// room for one task at most.
func (s *scheduler) admit() *caller {
	c := s.callers.first
	if c == nil || !s.fits() {
		return nil
	}
	s.ready.push(c.task)
	s.callers.remove(c)
	return c
}

// close refuses all callers. The workers end when ready is empty.
func (s *scheduler) close() {
	s.lock()
	defer s.mu.Unlock()
	s.closed = true
	for c := s.callers.first; c != nil; c = s.callers.first {
		s.callers.remove(c)
		c.refused = true
		c.answered <- struct{}{}
	}
	s.coming += s.idle
	s.idle = 0
	s.wake.Broadcast()
}

// ring is a queue that grows. Its memory, and not that of the tasks, holds the
// order. So a worker does not wait for the memory of a task under the lock.
type ring struct {
	jobs  []job // the length is a power of two, or 0
	first int   // the index of the oldest one, counted without end
	size  int
}

func (r *ring) push(t job) {
	if r.size == len(r.jobs) {
		r.grow()
	}
	r.jobs[(r.first+r.size)&(len(r.jobs)-1)] = t
	r.size++
}

func (r *ring) pop() job { //nolint:ireturn // a task has any result type
	slot := &r.jobs[r.first&(len(r.jobs)-1)]
	t := *slot
	*slot = nil // do not keep the task
	r.first++
	r.size--
	return t
}

func (r *ring) grow() {
	const smallest = 8
	jobs := make([]job, len(r.jobs)+max(smallest, len(r.jobs)))
	for i := range r.size {
		jobs[i] = r.jobs[(r.first+i)&(len(r.jobs)-1)]
	}
	r.jobs, r.first = jobs, 0
}

// caller is a call of [Pool.Go] that waits for a place.
type caller struct {
	task       job           // nil after the answer
	answered   chan struct{} // has room for the one value that is sent
	refused    bool          // the answer
	prev, next *caller
}

type callerList struct{ first, last *caller }

func (l *callerList) push(t job) *caller {
	c := &caller{task: t, answered: make(chan struct{}, 1), prev: l.last}
	if l.last == nil {
		l.first = c
	} else {
		l.last.next = c
	}
	l.last = c
	return c
}

func (l *callerList) remove(c *caller) {
	if c.prev == nil {
		l.first = c.next
	} else {
		c.prev.next = c.next
	}
	if c.next == nil {
		l.last = c.prev
	} else {
		c.next.prev = c.prev
	}
	c.task, c.prev, c.next = nil, nil, nil
}
