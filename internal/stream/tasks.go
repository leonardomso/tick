package stream

import (
	"context"
	"fmt"
	"iter"
	"sync/atomic"

	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/item"
)

// nameOfTasks is the name of the function that starts the tasks.
const nameOfTasks = "StreamTasks"

// Tasks is tick.StreamTasks.
func Tasks[T any](ctx context.Context, limit int, f func(context.Context, *Pusher[T]) error) iter.Seq2[T, error] {
	core.CheckStreamLimit(limit)
	label := func(t task[T], index int) (string, int) {
		if index == item.Producer {
			return nameOfTasks, core.Single
		}
		return t.name, core.Single
	}
	call := func(ctx context.Context, t task[T]) (T, error) { return t.f(ctx) }
	return func(yield func(T, error) bool) {
		s := begin(ctx, limit, false, label, call)
		defer s.leave()
		p := &Pusher[T]{stream: s, turn: make(chan struct{}, 1)}
		p.ctx, p.cancel = context.WithCancelCause(s.group.Context())
		s.queue.Failed = p.cancel
		p.users.Open()
		go p.produce(f)
		s.yieldAll(yield)
	}
}

type task[T any] struct {
	name string
	f    func(context.Context) (T, error)
}

// Pusher is tick.Pusher.
type Pusher[T any] struct {
	stream *stream[task[T], T]
	ctx    context.Context // of f; ends with the group, and also after a failure of a task
	cancel context.CancelCauseFunc

	users core.Gate     // f, and each Go that has not returned; the last one ends the producer
	turn  chan struct{} // holds the token of the Go that may use the queue
	free  int           // the places that the last Push left; only for the one with the turn

	err error                 // of f; read it once users is closed
	cut atomic.Pointer[error] // the first task that the end of the parent kept from starting
}

// Go starts f as a task.
func (p *Pusher[T]) Go(name string, f func(context.Context) (T, error)) {
	if !p.users.Enter() {
		panic(fmt.Sprintf("tick: task %q started after the function of StreamTasks had returned", name))
	}
	defer p.leave()
	if !p.push(task[T]{name, f}) && p.stream.parent.Err() != nil {
		err := core.NotStarted(name, core.Canceled(p.stream.parent))
		p.cut.CompareAndSwap(nil, &err)
	}
}

// push waits for a place, and reports false if the context ends first.
func (p *Pusher[T]) push(t task[T]) (ok bool) {
	select {
	case p.turn <- struct{}{}:
	case <-p.ctx.Done():
		return false
	}
	defer func() { <-p.turn }()
	if p.free == 0 {
		p.stream.queue.Room(p.ctx)
	}
	if p.ctx.Err() != nil {
		return false
	}
	p.free, ok = p.stream.queue.Push(t)
	return ok
}

// produce calls f. As in a Stream, it is not a task of the group, because it must run
// even if the context has already ended.
func (p *Pusher[T]) produce(f func(context.Context, *Pusher[T]) error) {
	returned := false
	defer p.leave()
	defer func() {
		if !returned {
			p.err = core.Unreturned(nameOfTasks, recover())
		}
		if p.err != nil {
			p.stream.ownEnd = p.stream.group.Context().Err() == nil && p.stream.parent.Err() == nil
			p.stream.group.Fail(p.err)
		}
	}()
	err := f(p.ctx, p)
	core.TryMethods(err) // a panic in them is one of f
	p.err = err
	returned = true
}

// leave ends the producer after f and each Go have returned.
func (p *Pusher[T]) leave() {
	if !p.users.Leave() {
		return
	}
	p.cancel(nil)
	err := p.err
	if cut := p.cut.Load(); err == nil && cut != nil {
		err = *cut
	}
	p.stream.finish(err)
}
