// Package item runs one function for many items, on the workers of a group. It is
// the engine of Map, ForEach and MapAll, and it has the queue of a stream.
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

// work is a function and the slice of items that it gets.
type work[T, R any] struct {
	group   *group.Group
	hook    *core.Hook
	name    string
	f       func(context.Context, T) (R, error)
	items   []T
	results []R
	highest int64 // the largest number of workers
	worker  func(context.Context, *error)
	keep    func(i int, err error) // of MapAll: takes a failure, and the other items go on

	_       [64]byte     // a write of next must not slow down the readers of the fields above
	next    atomic.Int64 // the items that were taken, and the tries to take one after the last
	workers atomic.Int64 // how often a worker wanted to start one more
}

// do runs the items. It returns the final error of the group.
func (w *work[T, R]) do(ctx context.Context, limit int) error {
	w.highest = int64(min(limit, len(w.items)))
	w.group = group.New(ctx, limit, w.keep != nil)
	w.hook = w.group.Hook()
	w.worker = w.run
	w.group.Spawn(w.name, w.worker)
	return w.group.Finish(nil)
}

// run is one worker. It takes items until there are no more, or until a failure ends
// the work. In a MapAll, only a panic does.
//
// One deferred function protects all the calls of a worker, because one for each call
// costs more than a short call. It finds the item that did not return in i.
func (w *work[T, R]) run(ctx context.Context, failure *error) { //nolint:cyclop,gocognit // the blocks for trace count too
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
	for first := true; *failure == nil; first = false {
		// These steps run for each item. So they are not in a function, which makes a
		// short item slower, even if Go inlines it.
		if trace.On {
			i = traceTake(&w.next, first)
		} else {
			i = int(w.next.Add(1)) - 1
		}
		if i >= len(w.items) {
			break
		}
		if trace.On {
			trace.Step(&w.next, "Look", nil, i+1)
		}
		if ctx.Err() != nil {
			*failure = w.refuse(i)
			if w.keep != nil {
				w.keep(i, *failure)
			}
			break
		}
		var began time.Time
		if first {
			w.startNext(i)
			began = time.Now()
		}
		if trace.On {
			trace.Step(&w.next, "Call", nil, i+1)
		}
		var err error
		if w.hook != nil {
			w.observed(ctx, i, failure)
		} else if w.results[i], err = w.f(ctx, w.items[i]); err != nil {
			core.TryMethods(err) // a panic in them is one of f
			*failure = err
		}
		if trace.On {
			trace.Step(&w.next, "End", nil, i+1)
		}
		if *failure != nil && w.keep != nil {
			w.keep(i, *failure)
			*failure = nil
		}
		if first && *failure == nil && time.Since(began) >= slow {
			w.startAll(i)
		}
	}
	returned = true
}

// observed calls the function for item i, and the hook around it.
func (w *work[T, R]) observed(ctx context.Context, i int, failure *error) {
	call := func(ctx context.Context) (R, error) { return w.f(ctx, w.items[i]) }
	core.Exec(ctx, w.hook, w.name, i, call, &w.results[i], failure)
}

// startNext starts another worker before the first item of this one. A chain of
// workers does not wake more of them than a short job needs.
func (w *work[T, R]) startNext(i int) {
	if i+1 < len(w.items) && w.addWorker(i) < w.highest {
		// If items remain at a cancel, this worker sees it too.
		w.group.SpawnExtra(w.name, w.worker)
	}
}

// startAll starts a worker for each CPU that has none yet. With slow items, the chain
// would reach the last CPU late.
func (w *work[T, R]) startAll(i int) {
	for cpus := int64(runtime.GOMAXPROCS(0)); w.workers.Load() < cpus && w.next.Load() < int64(len(w.items)); {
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

// traceTake takes an item and records that as a step of models/map. first is true for
// the first item of a worker. In a trace, next stands for the work.
func traceTake(next *atomic.Int64, first bool) int {
	done := trace.Order()
	defer done()
	n := next.Add(1)
	trace.Step(next, "Take", trace.State{"next": n}, first)
	return int(n) - 1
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
