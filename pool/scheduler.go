package pool

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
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
//
// A task whose context ends leaves the queue at once; see drop. So a canceled task holds
// back no other one.
type scheduler struct {
	pool  *Pool
	limit int // the largest number of workers
	queue int // the places

	mu      sync.Mutex
	workers []*poolWorker // all that the pool has needed so far. It never gets shorter
	ready   ring
	keys    map[any]*keyed // the last task of each key that is in use
	behind  int            // tasks that wait for an earlier one of their key
	callers callerList
	closed  bool

	free    int           // workers without a task, also those that workers does not have yet
	resting []*poolWorker // those of workers without a goroutine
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

	accepted         int64        // see Stats
	dropped, refused atomic.Int64 // see Stats. They change without the lock
}

// job is a poolTask of any result type, or a keyed. So the scheduler knows if a task
// has a key without a look at the memory of the task.
type job interface {
	run(p *Pool, w *poolWorker)
	// owner returns the context and the hook of the caller. The task has them until
	// forget, which a worker calls under the lock of the scheduler.
	owner() (context.Context, *core.Hook)
	forget()
	// drop ends a task that has left the queue because its context ended.
	drop(p *Pool)
	spot() *spot
	stepDropEnds(p *Pool)
}

// spot is what the pool must know to take a task out of the queue.
type spot struct {
	at   int                         // the number of the task in ready; see ring
	stop atomic.Pointer[func() bool] // ends the wait for the end of the context
}

// keyed is a task with a key.
type keyed struct {
	key    any
	task   job
	next   *keyed // the next task of the key, which waits for this one
	prev   *keyed // the task that this one waits for. nil if it does not wait for its key
	wanted bool   // callers.passed has gone by a caller who waits for this key
}

func (k *keyed) run(p *Pool, w *poolWorker)           { k.task.run(p, w) }
func (k *keyed) owner() (context.Context, *core.Hook) { return k.task.owner() }
func (k *keyed) forget()                              { k.task.forget() }
func (k *keyed) drop(p *Pool)                         { k.task.drop(p) }
func (k *keyed) spot() *spot                          { return k.task.spot() }
func (k *keyed) stepDropEnds(p *Pool)                 { k.task.stepDropEnds(p) }

// open starts without a worker. Each one is made when there is work for it, so a large
// limit costs nothing.
func (s *scheduler) open(p *Pool, limit, queue int) {
	s.pool, s.limit, s.queue, s.free, s.drain = p, limit, queue, limit, p.drain
	s.cpus, s.every = runtime.GOMAXPROCS(0), sweepEvery
	s.wake.L = &s.mu
	s.keys = map[any]*keyed{}
}

// everyone returns the workers that exist now.
func (s *scheduler) everyone() []*poolWorker {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.workers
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

// accept puts t in ready, or behind the last task of its key. It reports whether t has to
// wait there. If not, a free worker takes it soon.
func (s *scheduler) accept(t job) (waits bool) {
	s.accepted++
	if k, ok := t.(*keyed); ok {
		last := s.keys[k.key]
		s.keys[k.key] = k
		if last != nil {
			last.next, k.prev, k.wanted = k, last, last.wanted
			s.behind++
			return true
		}
	}
	s.ready.push(t)
	return s.ready.size > s.free
}

// release lets the next task of a key run after the one of k has ended. It forgets a
// key without tasks.
func (s *scheduler) release(k *keyed) {
	if k.next != nil {
		k.next.prev = nil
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

// drop takes t out of the queue, because its context has ended. It reports false if t is
// not there any more. If it reports true, the drain waits until the caller of drop leaves
// it. So Shutdown does not return before t has its result.
func (s *scheduler) drop(t job) bool {
	s.mu.Lock()
	if !s.remove(t) {
		s.mu.Unlock()
		return false
	}
	s.drain.Enter() // t was in the queue, so a worker is in the drain, or the pool itself is
	admitted := s.admit()
	w, call := s.call()
	s.stepDrop(t, admitted, call)
	s.mu.Unlock()
	if call {
		s.send(w)
	}
	if admitted != nil {
		admitted.answered <- struct{}{}
	}
	return true
}

// remove takes t out of ready, or out of the tasks of its key. It reports false if it did
// not find t.
func (s *scheduler) remove(t job) bool {
	k, ok := t.(*keyed)
	if !ok {
		return s.ready.remove(t)
	}
	if k.prev == nil {
		if !s.ready.remove(t) {
			return false
		}
		s.release(k)
		return true
	}
	k.prev.next = k.next
	if k.next != nil {
		k.next.prev = k.prev
	} else {
		s.keys[k.key] = k.prev
		k.prev.wanted = k.wanted
	}
	k.key, k.next, k.prev = nil, nil, nil
	s.behind--
	return true
}

// submit accepts t or returns the reason why not. Without wait, this reason can be
// ErrFull. queued reports whether t had to wait for a worker or its key when it was
// accepted.
func (s *scheduler) submit(ctx context.Context, t job, wait bool) (queued bool, err error) {
	s.mu.Lock()
	switch {
	case s.closed:
		s.stepSubmit(t, "closed", false)
		s.mu.Unlock()
		return false, ErrClosed
	case s.fits(t):
		queued = s.accept(t)
		w, call := s.call()
		s.stepSubmit(t, "in", call)
		s.mu.Unlock()
		if call {
			s.send(w)
		}
		return queued, nil
	case !wait:
		s.stepSubmit(t, "full", false)
		s.mu.Unlock()
		return false, ErrFull
	}
	c := s.callers.push(t)
	s.stepSubmit(t, "waiting", false)
	s.mu.Unlock()
	select {
	case <-c.answered:
	case <-ctx.Done():
		if s.giveUp(c) {
			return false, core.Canceled(ctx)
		}
		<-c.answered
	}
	if c.refused {
		s.stepAnswer(t)
		return false, ErrClosed
	}
	return c.queued, nil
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
	if s.idle == 0 && s.rested() == 0 || s.coming >= s.ready.size ||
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
	if last := len(s.resting) - 1; last >= 0 {
		w, s.resting = s.resting[last], s.resting[:last]
	} else {
		w = &poolWorker{pool: s.pool, number: len(s.workers) + 1}
		s.workers = append(s.workers, w)
	}
	s.drain.Enter() // the pool is open, or a worker calls, so the drain has not ended
	return w, true
}

// rested is the number of workers without a goroutine, also of those that do not exist yet.
func (s *scheduler) rested() int { return len(s.resting) + s.limit - len(s.workers) }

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
// becomes free makes room for one task at most, and so does a task that leaves the
// queue. A caller whose key is busy needs a place. If only a worker is free, the next
// caller without a busy key goes first.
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
		c.queued = s.accept(c.task)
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
//
// Each task has a number, which says where it is in jobs. A task that leaves before its
// turn leaves a gap.
type ring struct {
	jobs  []job // the length is a power of two, or 0
	first int   // the number of the oldest one, counted without end
	last  int   // the number of the next one to come
	size  int   // without the gaps
}

func (r *ring) slot(n int) *job { return &r.jobs[n&(len(r.jobs)-1)] }

func (r *ring) push(t job) {
	if r.last-r.first == len(r.jobs) {
		r.grow()
	}
	t.spot().at = r.last
	*r.slot(r.last) = t
	r.last++
	r.size++
}

// pop needs a ring with a task in it.
func (r *ring) pop() job { //nolint:ireturn // a task has any result type
	for {
		slot := r.slot(r.first)
		t := *slot
		r.first++
		if t != nil {
			*slot = nil // do not keep the task
			r.size--
			return t
		}
	}
}

// remove takes t out, and reports whether it was there. A task that a worker took is not
// there: the place of its number is empty, or has another task.
func (r *ring) remove(t job) bool {
	if len(r.jobs) == 0 {
		return false
	}
	slot := r.slot(t.spot().at)
	if *slot != t {
		return false
	}
	*slot = nil
	r.size--
	return true
}

// grow makes room for one more. If half of the places are gaps, it only closes the gaps.
func (r *ring) grow() {
	const smallest, factor = 8, 2
	old := *r
	if len(old.jobs) > 0 && r.size <= len(old.jobs)/2 {
		*r = ring{jobs: make([]job, len(old.jobs)), size: old.size}
		for n := old.first; n != old.last; n++ {
			if t := *old.slot(n); t != nil {
				t.spot().at = r.last
				*r.slot(r.last) = t
				r.last++
			}
		}
		return
	}
	r.jobs = make([]job, max(smallest, factor*len(old.jobs)))
	for n := old.first; n != old.last; n++ {
		*r.slot(n) = *old.slot(n) // each task keeps its number
	}
}

// caller is a call of [Pool.Go] that waits for a place.
type caller struct {
	task       job
	answered   chan struct{} // has room for the one value that is sent
	refused    bool          // the answer
	queued     bool          // accepted, and the task had to wait then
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
