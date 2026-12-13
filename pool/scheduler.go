package pool

import (
	"context"
	"runtime"
	"sync"

	"github.com/leonardomso/tick/internal/core"
)

// scheduler gives tasks to the workers. It knows nothing about results.
//
// A task that is accepted waits in ready. If an earlier task of its key has not ended,
// it waits behind that one, and no worker sees it. A task needs a place in the queue
// only if it waits for a key, or if no worker is free for it. A caller without a place
// waits in callers.
//
// To wake a goroutine costs more than a tiny task. So no more workers are on their
// way to ready than there are CPUs, and only one if the last task was tiny. But if
// the workers come late, each ready task calls one; see core.Calls. When a worker
// takes a task and others remain, it calls the next worker before it runs its own
// task. So each ready task gets a worker, even if all the others never end.
type scheduler struct {
	queue int // the places

	mu      sync.Mutex
	ready   ring
	keys    map[any]*keyed // the last task of each key that is in use
	behind  int            // tasks that wait for an earlier one of their key
	callers callerList
	closed  bool

	free   int // workers without a task
	idle   int // those of them that wait for wake
	coming int // those of them that will look at ready soon
	calls  core.Calls
	cpus   int
	tiny   bool // the last task ended before a worker could come
	wake   sync.Cond
}

// job is a poolTask of any result type, or a keyed. So the scheduler knows if a task
// has a key without a look at the memory of the task.
type job interface {
	run(p *Pool, w *poolWorker)
	// owner returns the context and the hook of the caller. The task has them until
	// forget, which a worker calls under the lock of the scheduler.
	owner() (context.Context, *core.Hook)
	forget()
}

// keyed is a task with a key.
type keyed struct {
	key    any
	task   job
	next   *keyed // the next task of the key, which waits for this one
	wanted bool   // callers.passed has gone by a caller who waits for this key
}

func (k *keyed) run(p *Pool, w *poolWorker)           { k.task.run(p, w) }
func (k *keyed) owner() (context.Context, *core.Hook) { return k.task.owner() }
func (k *keyed) forget()                              { k.task.forget() }

// open starts with all workers on their way.
func (s *scheduler) open(workers, queue int) {
	s.queue, s.free, s.coming = queue, workers, workers
	s.cpus = runtime.GOMAXPROCS(0)
	s.wake.L = &s.mu
	s.keys = map[any]*keyed{}
}

// waiting is the number of places that are taken.
func (s *scheduler) waiting() int { return s.behind + max(0, s.ready.size-s.free) }

// fits reports whether there is a place for t, or a free worker that can run it now.
func (s *scheduler) fits(t job) bool {
	if s.waiting() < s.queue {
		return true
	}
	return s.ready.size < s.free && !s.busy(t)
}

// busy reports whether t must wait for an earlier task of its key.
func (s *scheduler) busy(t job) bool {
	k, ok := t.(*keyed)
	return ok && s.keys[k.key] != nil
}

// accept puts t in ready, or behind the last task of its key.
func (s *scheduler) accept(t job) {
	k, ok := t.(*keyed)
	if !ok {
		s.ready.push(t)
		return
	}
	last := s.keys[k.key]
	s.keys[k.key] = k
	if last == nil {
		s.ready.push(t)
		return
	}
	last.next, k.wanted = k, last.wanted
	s.behind++
}

// release lets the next task of a key run after the one of k has ended. It forgets a
// key without tasks.
func (s *scheduler) release(k *keyed) {
	if k.next != nil {
		s.ready.push(k.next)
		s.behind--
	} else {
		delete(s.keys, k.key)
		if k.wanted {
			s.callers.passed = nil
		}
	}
	k.key, k.next = nil, nil // the caller may keep the task
}

// submit accepts t or returns the reason why not. Without wait, this reason can be
// ErrFull.
func (s *scheduler) submit(ctx context.Context, t job, wait bool) error {
	s.mu.Lock()
	switch {
	case s.closed:
		s.stepSubmit(t, "closed", false)
		s.mu.Unlock()
		return ErrClosed
	case s.fits(t):
		s.accept(t)
		call := s.call()
		s.stepSubmit(t, "in", call)
		s.mu.Unlock()
		if call {
			s.wake.Signal()
		}
		return nil
	case !wait:
		s.stepSubmit(t, "full", false)
		s.mu.Unlock()
		return ErrFull
	}
	c := s.callers.push(t)
	s.stepSubmit(t, "waiting", false)
	s.mu.Unlock()
	select {
	case <-c.answered:
	case <-ctx.Done():
		if s.giveUp(c) {
			return core.Canceled(ctx)
		}
		<-c.answered
	}
	if c.refused {
		s.stepAnswer(t)
		return ErrClosed
	}
	return nil
}

// giveUp reports whether c left before it got an answer.
func (s *scheduler) giveUp(c *caller) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c.left {
		return false
	}
	s.stepGiveUp(c.task)
	s.callers.remove(c)
	return true
}

// call reports whether to wake a worker for the tasks in ready.
func (s *scheduler) call() bool {
	if s.idle == 0 || s.coming >= s.ready.size || s.coming > 0 && (s.coming >= s.cpus || s.tiny && s.calls.Soon()) {
		return false
	}
	if s.coming == 0 && s.tiny {
		s.calls.Called()
	}
	s.idle--
	s.coming++
	return true
}

// next ends the task that w had, and returns its next one. It returns nil if w must
// end.
func (s *scheduler) next(w *poolWorker) job { //nolint:ireturn // a task has any result type
	s.mu.Lock()
	var admitted *caller
	if last := w.task; last != nil {
		last.forget()
		w.task = nil
		s.tiny = s.coming > 0
		s.free++
		if k, ok := last.(*keyed); ok {
			s.release(k)
		}
		admitted = s.admit()
	} else {
		s.coming--
		s.calls.Came()
	}
	for s.ready.size == 0 {
		if s.closed {
			s.stepNext(w, "end", nil, admitted, false)
			s.mu.Unlock()
			return nil
		}
		s.idle++
		s.stepNext(w, "sleep", nil, admitted, false)
		s.wake.Wait()
		s.coming--
		s.calls.Came()
	}
	t := s.ready.pop()
	s.free--
	w.task = t
	call := s.call()
	s.stepNext(w, "", t, admitted, call)
	s.mu.Unlock()
	if call {
		s.wake.Signal()
	}
	if admitted != nil { // then ready was not empty, so w did not sleep before this
		admitted.answered <- struct{}{}
	}
	return t
}

// admit accepts the task of the first caller for whom there is room. A worker that
// becomes free makes room for one task at most. A caller whose key is busy needs a
// place. If only a worker is free, the next caller without a busy key goes first.
func (s *scheduler) admit() *caller {
	c := s.callers.first
	switch {
	case c == nil || s.waiting() < s.queue:
	case s.ready.size < s.free:
		c = s.firstReady()
	default:
		return nil
	}
	if c != nil {
		s.accept(c.task)
		s.callers.remove(c)
	}
	return c
}

// firstReady returns the first caller whose key is not busy. It looks at a caller once,
// and again only after a key has become free that a caller wants. So a crowd that waits
// for one key costs nothing for the others.
func (s *scheduler) firstReady() *caller {
	c := s.callers.first
	if s.callers.passed != nil {
		c = s.callers.passed.next
	}
	for ; c != nil; c = c.next {
		k, ok := c.task.(*keyed)
		if !ok || s.keys[k.key] == nil {
			return c
		}
		s.keys[k.key].wanted = true
		s.callers.passed = c
	}
	return nil
}

// close refuses all callers. The workers end when ready is empty.
func (s *scheduler) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	s.coming += s.idle
	s.idle = 0
	s.stepClose()
	s.wake.Broadcast()
	for c := s.callers.first; c != nil; c = s.callers.first {
		s.callers.remove(c)
		c.refused = true
		c.answered <- struct{}{}
	}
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
	task       job
	answered   chan struct{} // has room for the one value that is sent
	refused    bool          // the answer
	left       bool          // it is in the list no more
	prev, next *caller
}

type callerList struct {
	first, last *caller
	passed      *caller // it and all before it wait for a busy key
}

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
	if l.passed == c {
		l.passed = c.prev
	}
	c.left, c.prev, c.next = true, nil, nil
}
