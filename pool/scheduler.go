package pool

import (
	"context"
	"runtime"
	"sync"
	"time"

	"github.com/leonardomso/tick/internal/core"
)

// sweepEvery is the time between two calls of sweep. A goroutine that has no work ends
// after one or two of them.
const sweepEvery = time.Second

// scheduler gives tasks to the workers. It knows nothing about results.
//
// A task that is accepted waits in ready. If an earlier task of its key has not ended,
// it waits behind that one, and no worker sees it. A task needs a place in the queue
// only if it waits for a key, or if no worker is free for it. A caller without a place
// waits in callers.
//
// A worker gets a goroutine when there is work for it. If ready is empty, the goroutine
// sleeps. Each second, sweep ends those that the pool did not need since the last
// time. So a pool without work holds no goroutine, also if its owner forgets it. The
// goroutine does not end at once, because a new one must grow its stack again. For a
// task that needs 16 KB, that makes the cost 9 times as high.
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

	free    int           // workers without a task
	resting []*poolWorker // those of them without a goroutine
	idle    int           // those of them that wait for wake
	coming  int           // those of them that will look at ready soon
	leaving int           // those of them that end soon, unless they find a task
	calls   core.Calls
	cpus    int
	tiny    bool // the last task ended before a worker could come
	wake    sync.Cond
	drain   *core.Drain // counts the goroutines, and the pool until close

	every    time.Duration // between two calls of sweep. A test sets a short time
	sweeping bool          // a timer will call sweep
	unneeded int           // the lowest value of idle since the last sweep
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

// open starts with all workers at rest.
func (s *scheduler) open(workers []poolWorker, queue int, drain *core.Drain) {
	s.queue, s.free, s.drain = queue, len(workers), drain
	s.cpus, s.every = runtime.GOMAXPROCS(0), sweepEvery
	s.wake.L = &s.mu
	s.keys = map[any]*keyed{}
	s.resting = make([]*poolWorker, len(workers))
	for i := range workers {
		s.resting[len(workers)-1-i] = &workers[i] // the first one starts first
	}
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
		w, call := s.call()
		s.stepSubmit(t, "in", call)
		s.mu.Unlock()
		if call {
			s.send(w)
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

// call reports whether to send a worker for the tasks in ready. The caller gives w to
// send after it has released the lock.
func (s *scheduler) call() (w *poolWorker, ok bool) {
	last := len(s.resting) - 1
	if s.idle == 0 && last < 0 || s.coming >= s.ready.size ||
		s.coming > 0 && (s.coming >= s.cpus || s.tiny && s.calls.Soon()) {
		return nil, false
	}
	if s.coming == 0 && s.tiny {
		s.calls.Called()
	}
	s.coming++
	if s.idle > 0 {
		s.idle--
		s.unneeded = min(s.unneeded, s.idle)
		return nil, true
	}
	w, s.resting = s.resting[last], s.resting[:last]
	s.drain.Enter() // the pool is open, or a worker calls, so the drain has not ended
	return w, true
}

// send starts a goroutine for w. If w is nil, it wakes one that sleeps.
func (s *scheduler) send(w *poolWorker) {
	if w == nil {
		s.wake.Signal()
	} else {
		go core.Keep(w, struct{}{})
	}
}

// sleep waits for a call or a sweep. It reports whether the goroutine of w goes on.
func (s *scheduler) sleep() bool {
	s.wake.Wait()
	if s.leaving == 0 {
		s.coming--
		s.calls.Came()
		return true
	}
	// Any worker can leave for those that sweep chose, because all are equal.
	s.leaving--
	return s.ready.size > 0
}

// sweepLater starts the timer, if it does not run.
func (s *scheduler) sweepLater() {
	if !s.sweeping {
		s.sweeping, s.unneeded = true, s.idle
		time.AfterFunc(s.every, s.sweep)
	}
}

// sweep ends the goroutines that the pool did not need since the last time. The timer
// runs only while a worker sleeps, so nothing holds a pool that its owner forgot.
func (s *scheduler) sweep() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sweeping = false
	if s.closed { // no worker sleeps any more
		return
	}
	n := s.unneeded
	s.idle -= n
	s.leaving += n
	s.stepSweep(n)
	for range n {
		s.wake.Signal()
	}
	if s.idle > 0 {
		s.sweepLater()
	}
}

// next ends the task that w had, and returns its next one. It returns nil if the
// goroutine of w must end. Another one can then start for w at once.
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
		if !s.closed {
			s.idle++
			s.sweepLater()
			s.stepNext(w, "sleep", nil, admitted, false)
			if s.sleep() {
				continue
			}
		}
		s.resting = append(s.resting, w)
		s.stepNext(w, "rest", nil, admitted, false)
		s.mu.Unlock()
		return nil
	}
	t := s.ready.pop()
	s.free--
	w.task = t
	next, call := s.call()
	s.stepNext(w, "", t, admitted, call)
	s.mu.Unlock()
	if call {
		s.send(next)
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

// close refuses all callers. The goroutines end when ready is empty.
func (s *scheduler) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	first := !s.closed
	s.closed = true
	s.coming += s.idle
	s.idle = 0
	s.stepClose()
	s.wake.Broadcast()
	if first {
		s.drain.Leave()
	}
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
