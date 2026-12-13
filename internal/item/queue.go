package item

import (
	"context"
	"sync"

	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/group"
	"github.com/leonardomso/tick/internal/trace"
)

// firstPlaces is how many places a queue starts with, if its limit is not lower.
const firstPlaces = 16

// Queue runs a function for items that come one by one, and gives the results in
// order. It has three users:
//
//   - The producer calls Room, Push and at the end Close or Fail. With several
//     producers, only one of them may be in Room or Push at a time.
//   - The workers are tasks of the group. The queue starts them.
//   - The reader calls Next.
//
// The items are in a ring. Each one keeps its place from Push until the reader has its
// result. At most limit places are in use.
//
// With ByEnd, a result takes the next place that has none, and not that of its item. This
// place is free, because a worker has taken the item that was there. So the reader gets
// the results in the order in which the calls end, and the rest of the queue is the same.
// The name of an item must then not depend on the item.
type Queue[T, R any] struct {
	group  *group.Group
	parent context.Context // of the group
	hook   *core.Hook
	label  func(item T, index int) (string, int) // see NewQueue
	f      func(context.Context, T) (R, error)
	limit  int
	worker func(context.Context, *error)

	// Failed, if it is not nil, is called once, with the first failure of a call. Set it
	// before the first Push. It must not use the queue.
	Failed func(err error)

	room  chan struct{} // wakes the producer
	ready chan struct{} // wakes the reader

	mu   sync.Mutex
	ring []place[T, R] // a power of two, so that & finds the place of an item

	// Item i is in the ring if read <= i < pushed. A worker has taken it if i < taken.
	read, taken, pushed int

	closed  bool // no more items come
	failed  bool // a call failed, so no item starts anymore
	refused bool // the context ended, and the reader has refused what was not taken

	producerWaits bool
	readerWaits   bool
	waking        bool // a worker is on its way to look for an item

	// ByEnd gives the results in the order in which the calls end. Set it before the
	// first Push. The group must cancel its tasks on a failure.
	ByEnd bool
	cut   bool // with ByEnd: the producer failed, so no result is stored anymore

	items   sync.Cond // an idle worker waits here
	idle    int       // workers that wait
	workers int       // workers that were started
	ended   int       // with ByEnd: the calls that have ended; read <= ended <= taken
}

// place is one item, and later its result.
type place[T, R any] struct {
	Outcome[R]

	item T
	done bool
}

// Outcome is how the call for an item ended.
type Outcome[R any] struct {
	Val R
	Err error
	// Own says that the call failed before any cancel. Its error can still match
	// [context.Canceled], for example if a server hung up.
	Own bool
}

// Producer is the index for which a queue asks the name of the producer.
const Producer = -1

// NewQueue returns a queue that runs f on g, whose context derives from parent. g must
// have the same limit, and no other tasks.
//
// label returns the name of an item, and its index in errors. For the index [Producer],
// it returns the name of the function that gives the items.
func NewQueue[T, R any](
	parent context.Context, g *group.Group, limit int,
	label func(T, int) (string, int), f func(context.Context, T) (R, error),
) *Queue[T, R] {
	q := &Queue[T, R]{
		group: g, parent: parent, hook: g.Hook(), label: label, f: f, limit: limit,
		room: make(chan struct{}, 1), ready: make(chan struct{}, 1),
	}
	size := 1
	for size < min(limit, firstPlaces) {
		size *= 2
	}
	q.ring = make([]place[T, R], size)
	q.items.L = &q.mu
	g.SetNames(q)
	q.worker = q.work
	return q
}

// step records a step of models/stream. Call it with the lock, and only if trace.On.
func (q *Queue[T, R]) step(action string, params ...any) { trace.Step(q, action, nil, params...) }

func (q *Queue[T, R]) at(i int) *place[T, R] { return &q.ring[i&(len(q.ring)-1)] }

// Room waits until a new result has a place, or until ctx ends. It reports false if a
// call has failed.
func (q *Queue[T, R]) Room(ctx context.Context) bool {
	q.mu.Lock()
	for {
		if q.failed || q.pushed-q.read < q.limit || ctx.Err() != nil {
			ok := !q.failed
			q.mu.Unlock()
			return ok
		}
		q.producerWaits = true
		if trace.On {
			q.step("WaitRoom")
		}
		q.mu.Unlock()
		select {
		case <-q.room:
		case <-ctx.Done():
		}
		q.mu.Lock()
		q.producerWaits = false
	}
}

// Push adds an item. It reports false if a call has failed, and then does not add it.
// free is the number of places that are left. Only the producer takes one, so it needs
// Room only if free is 0.
func (q *Queue[T, R]) Push(item T) (free int, ok bool) {
	q.mu.Lock()
	if q.failed {
		q.mu.Unlock()
		return 0, false
	}
	if q.pushed-q.read == len(q.ring) {
		q.grow()
	}
	i := q.pushed
	q.pushed++
	q.at(i).item = item
	if trace.On {
		q.step("Push")
	}
	start := false
	if q.refused {
		q.refuse()
		q.wakeReader(i)
	} else {
		start = q.wakeWorker()
	}
	free = q.limit - (q.pushed - q.read)
	q.mu.Unlock()
	if start {
		q.startWorker()
	}
	return free, true
}

// grow doubles the ring. So a limit far above the number of items costs no memory.
func (q *Queue[T, R]) grow() {
	old := q.ring
	q.ring = make([]place[T, R], len(old)+len(old))
	for i := q.read; i < q.pushed; i++ {
		*q.at(i) = old[i&(len(old)-1)]
	}
}

// Close says that no more items come.
func (q *Queue[T, R]) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.close(q.pushed)
}

// Fail is Close for a producer that failed, in a queue with ByEnd. The reader gets only
// the results from before that. The group gets err in the same step, so that no call can
// end in between.
func (q *Queue[T, R]) Fail(err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.fail(err)
	q.cut = true
	q.close(q.read)
}

// close wakes the reader if it waits for result i, which does not come.
func (q *Queue[T, R]) close(i int) {
	q.closed = true
	if trace.On {
		q.step("Close")
	}
	q.items.Broadcast()
	q.wakeReader(i)
}

// fail records the error of a call in one step with the end of the queue. A panic also
// cancels the group in that step.
func (q *Queue[T, R]) fail(err error) {
	if core.MeaningOf(q.group.Context(), err) != core.Echo {
		if q.Failed != nil && !q.failed {
			defer q.Failed(err) // after the group has the error
		}
		q.failed = true
	}
	q.group.Fail(err)
}

// Next waits for the next result. It reports false if the queue is closed and has no
// more results. It gives a result that is ready even while the producer waits.
func (q *Queue[T, R]) Next() (Outcome[R], bool) {
	ctx := q.group.Context()
	q.mu.Lock()
	defer q.mu.Unlock()
	for {
		if q.read == q.taken && ctx.Err() != nil {
			q.refused = true
			q.refuse()
		}
		if q.read < q.pushed && q.at(q.read).done {
			return q.get(), true
		}
		if q.closed && (q.read == q.pushed || q.cut) {
			if trace.On {
				q.step("GotEnd")
			}
			return Outcome[R]{}, false
		}
		q.sleep(q.refused || q.read < q.taken && ctx.Err() != nil)
	}
}

// sleep waits for a wake, or for the cancel if the reader has not seen it yet. After it,
// only the producer or a worker can answer, so one of them can be stuck.
func (q *Queue[T, R]) sleep(canceled bool) {
	q.readerWaits = true
	if trace.On {
		q.step("Sleep")
	}
	q.mu.Unlock()
	if canceled {
		q.group.WatchStuck()
		<-q.ready
	} else {
		select {
		case <-q.ready:
		case <-q.group.Context().Done():
		}
	}
	q.mu.Lock()
	q.readerWaits = false
}

// get takes the next result out of the ring.
func (q *Queue[T, R]) get() Outcome[R] {
	if trace.On {
		q.step("Got", q.read)
	}
	p := q.at(q.read)
	out := p.Outcome
	*p = place[T, R]{} // do not keep it
	q.read++
	if q.producerWaits {
		q.producerWaits = false
		wake(q.room)
	}
	return out
}

// refuse ends the items that no worker has taken, because the context has ended. The
// worker for them can be missing, since the group starts none after a cancel. No worker
// has an item then, so with ByEnd too, the place of each item is the next one. After Fail,
// the reader gets the error of the producer and not these.
func (q *Queue[T, R]) refuse() {
	for ; q.taken < q.pushed && !q.cut; q.taken++ {
		p := q.at(q.taken)
		p.Err = core.NotStarted(core.Label(q.label(p.item, q.taken)), core.Canceled(q.group.Context()))
		p.done = true
		if q.ByEnd {
			q.ended++
		}
	}
}

// Running returns the name of each call that runs now, and then that of the producer if
// it has not ended.
func (q *Queue[T, R]) Running() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	var names []string
	var none T
	for i := q.read; i < q.taken; i++ {
		p := q.at(i)
		switch {
		case q.ByEnd && i >= q.ended: // another result can have this place
			names = append(names, q.name(none, i))
		case !q.ByEnd && !p.done:
			names = append(names, q.name(p.item, i))
		}
	}
	if !q.closed {
		names = append(names, q.name(none, Producer))
	}
	return names
}

func (q *Queue[T, R]) name(item T, index int) string {
	name, _ := q.label(item, index)
	return name
}

// wakeReader wakes the reader if it waits for item i.
func (q *Queue[T, R]) wakeReader(i int) {
	if q.readerWaits && i == q.read {
		q.readerWaits = false
		wake(q.ready)
	}
}

// wakeWorker finds a worker for the items that were not taken. If it reports true, the
// caller must start one, without the lock.
//
// Only one worker at a time is on its way, except after Close. It wakes the next one when
// it has taken its item. So a few short items do not wake more workers than they need.
func (q *Queue[T, R]) wakeWorker() (start bool) {
	if q.waking || q.taken == q.pushed || q.failed {
		return false
	}
	if q.idle > 0 {
		q.waking = true
		q.items.Signal()
		return false
	}
	if q.workers == q.limit {
		return false
	}
	q.waking = true
	q.workers++
	return true
}

// startWorker never waits, because each worker of the group is one of the queue. If the
// context has ended, the group starts none, and the reader refuses the items.
func (q *Queue[T, R]) startWorker() { q.group.SpawnExtra("", q.worker) }

func wake(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default: // it was already woken
	}
}

// work is one worker. As in a Map, one deferred function protects all its calls.
func (q *Queue[T, R]) work(ctx context.Context, _ *error) {
	var c call[T, R]
	returned := false
	defer func() {
		if !returned {
			if c.out.Err == nil { // Exec has set it, if the hook saw the call
				c.out.Err = core.Unreturned(core.Label(q.label(c.item, c.index)), recover())
			}
			q.finish(&c)
		}
	}()
	for q.take(&c) {
		switch {
		case ctx.Err() != nil:
			c.out.Err = core.NotStarted(core.Label(q.label(c.item, c.index)), core.Canceled(ctx))
		case q.hook != nil:
			q.observed(ctx, &c)
		default:
			val, err := q.f(ctx, c.item)
			if err != nil {
				core.TryMethods(err) // a panic in them is one of f
			}
			c.out.Val, c.out.Err = val, err
		}
		if c.out.Err != nil {
			c.out.Own = ctx.Err() == nil && q.parent.Err() == nil
		}
	}
	returned = true
}

// call is the item that a worker has.
type call[T, R any] struct {
	index int
	item  T
	out   Outcome[R]
	has   bool
}

func (q *Queue[T, R]) observed(ctx context.Context, c *call[T, R]) {
	name, index := q.label(c.item, c.index)
	item := c.item
	core.Exec(ctx, q.hook, name, index, func(ctx context.Context) (R, error) { return q.f(ctx, item) }, &c.out.Val, &c.out.Err)
}

// take stores the result of the item in c, and then waits for another one. Both use the
// lock only once. It reports false if no item comes anymore.
func (q *Queue[T, R]) take(c *call[T, R]) bool {
	q.mu.Lock()
	if c.has {
		q.store(c)
	} else {
		q.waking = false // a new worker
	}
	for q.taken == q.pushed || q.failed {
		if trace.On {
			q.step("NoItem")
		}
		if q.closed || q.failed {
			q.mu.Unlock()
			return false
		}
		q.idle++
		q.items.Wait()
		q.idle--
		q.waking = false
	}
	if trace.On {
		q.step("Take", q.taken)
	}
	p := q.at(q.taken)
	c.index, c.item, c.has = q.taken, p.item, true
	if q.ByEnd { // another result can take this place, and Running does not need the item
		var none T
		p.item = none
	}
	q.taken++
	start := q.wakeWorker()
	q.mu.Unlock()
	if start {
		q.startWorker()
	}
	return true
}

// finish stores the failure of a call that did not return. The worker ends.
func (q *Queue[T, R]) finish(c *call[T, R]) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.store(c)
	if trace.On {
		q.step("NoItem")
	}
}

func (q *Queue[T, R]) store(c *call[T, R]) {
	if c.out.Err != nil {
		q.fail(c.out.Err) // before done, so that the reader sees the canceled group
	}
	if trace.On {
		q.step("Store", c.index)
	}
	i := c.index
	if q.ByEnd {
		i = q.ended
		q.ended++
	}
	if !q.cut {
		p := q.at(i)
		var none T
		p.item, p.Outcome, p.done = none, c.out, true
		q.wakeReader(i)
	}
	*c = call[T, R]{} // do not keep it
}
