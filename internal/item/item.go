// Package item runs one function for many items, on the workers of a group. It is
// the engine of Map, MapAll, ForEach and ForEachIndex, and it has the queue of a
// stream.
package item

import (
	"context"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/group"
	"github.com/leonardomso/tick/internal/trace"
)

// slow is the time from which a call is worth a worker on every CPU. Shorter calls
// gain nothing from more workers: these would only wait for each other.
const slow = 2 * time.Microsecond

// work is a function and the items that it gets. The function is one of f, each and
// index. The worker calls it directly, because a closure around it costs about as much
// as a tiny item. The order of the fields matters for tiny items too.
type work[T, R any] struct {
	group   *group.Group
	hook    *core.Hook // nil if it does not see each item
	name    string
	f       func(context.Context, T) (R, error) // of Map and MapAll
	items   []T
	results []R   // for f
	highest int64 // the largest number of workers
	worker  func(context.Context, *error)
	keep    func(i int, err error)           // of MapAll: takes a failure, and the other items go on
	each    func(context.Context, T) error   // of ForEach
	index   func(context.Context, int) error // of ForEachIndex, which has no items
	size    int64                            // number of items

	_       [64]byte     // a write of next must not slow down the readers of the fields above
	next    atomic.Int64 // the items that were taken, and the tries to take one after the last
	workers atomic.Int64 // how often a worker wanted to start one more
}

// do runs the items. It returns the final error of the group.
func (w *work[T, R]) do(ctx context.Context, limit int) error {
	w.highest = min(int64(limit), w.size)
	w.group = group.New(ctx, limit, w.keep != nil)
	if hook := w.group.Hook(); core.SeesTasks(hook) {
		w.hook = hook
	}
	w.worker = w.run
	w.group.Spawn(w.name, w.worker)
	return w.group.Finish(nil)
}

// run is one worker.
//
// One deferred function protects all the calls of a worker, because one for each call
// costs more than a short call. It finds the item that did not return in i.
func (w *work[T, R]) run(ctx context.Context, failure *error) {
	i, returned := 0, false
	defer func() {
		if returned {
			return
		}
		if *failure == nil { // Exec has set it, if the hook saw the call
			*failure = core.Unreturned(core.Label(w.name, i), recover())
		}
		if w.keep != nil {
			w.keep(i, *failure)
			*failure = nil // the group has it
			w.replace()
		}
	}()
	w.loop(ctx, &i, failure)
	if *failure != nil && w.keep != nil { // the context has ended
		w.keep(i, *failure)
	}
	returned = true
}

// loop takes items until there are no more, or until a failure ends the work. In a
// MapAll, only the end of the context does. loop stores the item that it calls in at.
// Without a hook, it leaves all the items after the first one to rest.
//
// The steps run for each item. So only those that a normal build leaves out are in a
// function, because another one makes a short item slower, even if Go inlines it.
func (w *work[T, R]) loop(ctx context.Context, at *int, failure *error) { //nolint:cyclop // see above
	for first := true; *failure == nil; first = false {
		taken := w.take(first)
		if taken > w.size { // before the conversion, since taken may not fit in an int of 32 bits
			return
		}
		i := int(taken) - 1
		*at = i
		w.step("Look", i)
		if ctx.Err() != nil {
			*failure = w.refuse(i)
			return
		}
		var began time.Time
		if first {
			w.startNext(i)
			began = time.Now()
		}
		w.step("Call", i)
		var err error
		switch {
		case w.hook != nil:
			w.observed(ctx, i, failure)
		case w.f != nil:
			w.results[i], err = w.f(ctx, w.items[i])
		case w.each != nil:
			err = w.each(ctx, w.items[i])
		default: // also if the caller gave no function, which is a panic of the item
			err = w.index(ctx, i)
		}
		if err != nil {
			core.TryMethods(err) // a panic in them is one of the function
			*failure = err
		}
		w.step("End", i)
		if *failure != nil && w.keep != nil {
			w.keep(i, *failure)
			*failure = nil
		}
		if first && *failure == nil {
			if time.Since(began) >= slow {
				w.startAll(i)
			}
			if w.hook == nil {
				*failure = w.rest(ctx, at)
				return
			}
		}
	}
}

// rest is loop for the items after the first one of a worker, without a hook. Such an
// item can be tiny. So each kind of function has its own loop, because one loop for all
// of them makes a tiny item about 10% slower.
func (w *work[T, R]) rest(ctx context.Context, at *int) error {
	switch {
	case w.f != nil:
		return w.restOfMap(ctx, at)
	case w.each != nil:
		return w.restOfEach(ctx, at)
	}
	return w.restOfIndex(ctx, at)
}

func (w *work[T, R]) restOfMap(ctx context.Context, at *int) error {
	f, size, items, results := w.f, w.size, w.items, w.results
	for {
		taken := w.take(false)
		if taken > size {
			return nil
		}
		i := int(taken) - 1
		*at = i
		w.step("Look", i)
		if ctx.Err() != nil {
			return w.refuse(i)
		}
		w.step("Call", i)
		var err error
		if results[i], err = f(ctx, items[i]); err != nil {
			if failure := w.failed(i, err); failure != nil {
				return failure
			}
			continue
		}
		w.step("End", i)
	}
}

// restOfEach compares with the length of items, so that Go knows more about the index.
// With size, a tiny item is 6% slower.
func (w *work[T, R]) restOfEach(ctx context.Context, at *int) error {
	f, items := w.each, w.items
	for {
		taken := w.take(false)
		if taken > int64(len(items)) {
			return nil
		}
		i := int(taken) - 1
		*at = i
		w.step("Look", i)
		if ctx.Err() != nil {
			return w.refuse(i)
		}
		w.step("Call", i)
		if err := f(ctx, items[i]); err != nil {
			return w.failed(i, err)
		}
		w.step("End", i)
	}
}

func (w *work[T, R]) restOfIndex(ctx context.Context, at *int) error {
	f, size := w.index, w.size
	for {
		taken := w.take(false)
		if taken > size {
			return nil
		}
		i := int(taken) - 1
		*at = i
		w.step("Look", i)
		if ctx.Err() != nil {
			return w.refuse(i)
		}
		w.step("Call", i)
		if err := f(ctx, i); err != nil {
			return w.failed(i, err)
		}
		w.step("End", i)
	}
}

// failed ends item i with err. It returns the error that ends the worker, or nil in a
// MapAll.
func (w *work[T, R]) failed(i int, err error) error {
	core.TryMethods(err) // a panic in them is one of the function
	w.step("End", i)
	if w.keep != nil {
		w.keep(i, err)
		return nil
	}
	return err
}

// observed calls the function for item i, and the hook around it.
func (w *work[T, R]) observed(ctx context.Context, i int, failure *error) {
	var result R // Exec needs a place for it, also if there is none
	place := &result
	if w.results != nil {
		place = &w.results[i]
	}
	core.Exec(ctx, w.hook, w.name, i, func(ctx context.Context) (none R, err error) {
		switch {
		case w.f != nil:
			return w.f(ctx, w.items[i])
		case w.each != nil:
			return none, w.each(ctx, w.items[i])
		}
		return none, w.index(ctx, i)
	}, place, failure)
}

// startNext starts another worker before the first item of this one. A chain of
// workers does not wake more of them than a short job needs.
func (w *work[T, R]) startNext(i int) {
	if int64(i)+1 < w.size && w.addWorker(i) < w.highest {
		// If items remain at a cancel, this worker sees it too.
		w.group.SpawnExtra(w.name, w.worker)
	}
}

// startAll starts a worker for each CPU that has none yet. With slow items, the chain
// would reach the last CPU late.
func (w *work[T, R]) startAll(i int) {
	for cpus := int64(runtime.GOMAXPROCS(0)); w.workers.Load() < cpus && w.next.Load() < w.size; {
		if w.addWorker(i) >= w.highest {
			return
		}
		w.group.SpawnExtra(w.name, w.worker)
	}
}

// addWorker counts the workers that the worker of item i, and others, wanted to
// start.
func (w *work[T, R]) addWorker(i int) int64 {
	if trace.On {
		done := trace.Order()
		defer done()
	}
	n := w.workers.Add(1)
	if trace.On {
		trace.Step(&w.next, "Count", trace.State{"count": n}, i+1)
	}
	return n
}

// take returns the number of the next item, from 1 on. After the last item it is larger
// than size. first is true for the first item of a worker.
func (w *work[T, R]) take(first bool) int64 {
	if trace.On {
		return traceTake(&w.next, first)
	}
	return w.next.Add(1)
}

// step records a step of models/map. A normal build has nothing of it.
func (w *work[T, R]) step(action string, i int) {
	if trace.On {
		trace.Step(&w.next, action, nil, i+1)
	}
}

// traceTake takes an item and records that as a step of models/map. first is true for
// the first item of a worker. In a trace, next stands for the work.
func traceTake(next *atomic.Int64, first bool) int64 {
	done := trace.Order()
	defer done()
	n := next.Add(1)
	trace.Step(next, "Take", trace.State{"next": n}, first)
	return n
}

// refuse returns the error of item i, which never runs because the context has ended.
func (w *work[T, R]) refuse(i int) error {
	return core.NotStarted(core.Label(w.name, i), core.Canceled(w.group.Context()))
}

// replace starts a worker for one that a call has ended with runtime.Goexit. That one
// still has its slot of the group, so it cannot wait for the other one itself.
func (w *work[T, R]) replace() {
	w.group.Enter()
	go func() {
		defer w.group.Leave()
		w.group.SpawnExtra(w.name, w.worker)
	}()
}
