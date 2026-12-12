// Package stream runs a function for each item of a sequence, and gives the results
// in order.
package stream

import (
	"context"
	"errors"
	"iter"
	"sync"
	"sync/atomic"

	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/group"
	"github.com/leonardomso/tick/internal/trace"
)

// errStreamEnded is the cause of the context of a stream that its reader has
// left.
var errStreamEnded = errors.New("tick: stream ended")

// New is tick.Stream.
func New[T, R any](ctx context.Context, limit int, name string, items iter.Seq[T], f func(context.Context, T) (R, error)) iter.Seq2[R, error] {
	core.CheckLimit(limit)
	return func(yield func(R, error) bool) {
		s := &stream[T, R]{
			parent: ctx,
			// As in RunAll, a failure cancels nothing, and a panic everything.
			group: group.New(ctx, limit, true),
			name:  name,
			f:     f,
			room:  make(chan struct{}, limit),
		}
		s.queue.filled.L = &s.queue.mu
		defer s.leave()
		s.group.Enter() // the group then waits for the producer
		go s.produce(items)
		for {
			r, more, err := s.next()
			if !more || !yield(r, err) || err != nil {
				return
			}
		}
	}
}

// stream is one range over a stream. The producer goroutine takes items from
// the sequence and starts a task of the group for each. The reader, which is
// the goroutine that ranges, waits for the tasks in the same order.
type stream[T, R any] struct {
	parent context.Context
	group  *group.Group // its context ends with parent, with a panic, or when the reader leaves
	name   string
	f      func(context.Context, T) (R, error)

	room  chan struct{}       // a token for each result that is unread
	queue fifo[*core.Task[R]] // the unread ones, in order; closed by the producer
	end   error               // how the producer ended; read it once queue is closed
	shown error               // the error that the reader yielded

	read int          // the results that next has returned
	own  atomic.Int64 // 1 + the index of the first call that failed before any cancel, or 0
}

// produce takes the items and starts their tasks. Its error, if any, comes
// after all the results. It is not a task of the group, because it must run
// even if ctx has already ended. Only items knows if there was more work to
// cut.
func (s *stream[T, R]) produce(items iter.Seq[T]) {
	defer s.group.Leave()
	issued := 0
	returned := false
	defer func() {
		if !returned {
			s.end = core.Unreturned(core.Label(s.name, issued), recover())
		}
		if s.end != nil {
			s.group.Fail(s.end) // before close, so that the reader sees the cancel
		}
		s.step("Close")
		s.queue.close()
	}()
	if s.wantsItem() {
		for item := range items {
			if s.group.Context().Err() != nil {
				// A cut of the parent is an error. A panic or a reader that left
				// has its own way to end the stream.
				if s.parent.Err() != nil {
					s.end = core.NotStarted(core.Label(s.name, issued), core.Canceled(s.parent))
				}
				s.step("Drop")
				break
			}
			if s.group.HasFailed() {
				s.step("Drop")
				break // while items was busy
			}
			t := s.start(issued, item)
			s.step("Push") // before push, so that Pop comes after it
			s.queue.push(t)
			issued++
			if !s.wantsItem() {
				break
			}
		}
	}
	returned = true
}

// start gives the call for item to the group.
func (s *stream[T, R]) start(index int, item T) *core.Task[R] {
	return group.Start(s.group, s.name, index, func(ctx context.Context) (R, error) {
		r, err := s.f(ctx, item)
		if err != nil {
			s.noteOwn(index)
		}
		return r, err
	})
}

// noteOwn records that a call failed, unless a cancel may be the reason. Its
// error can still match [context.Canceled], for example if a server hung up.
// The reader may look at it only after a real cancel, and must not mix them up.
func (s *stream[T, R]) noteOwn(index int) {
	if s.group.Context().Err() != nil || s.parent.Err() != nil {
		return
	}
	n := int64(index) + 1
	for old := s.own.Load(); old == 0 || n < old; old = s.own.Load() {
		if s.own.CompareAndSwap(old, n) {
			return
		}
	}
}

// wantsItem waits until a new result has a place. It reports false if no more
// items are wanted.
//
// When the parent has ended, it reports true without waiting. If there is a
// next item, that item is the work that was cut, and the stream must say so. If
// there is none, the stream is complete.
func (s *stream[T, R]) wantsItem() bool {
	select {
	case s.room <- struct{}{}:
		s.step("TakeToken")
	case <-s.group.Context().Done():
		s.step("SkipToken")
	}
	wants := !s.group.HasFailed() && (s.group.Context().Err() == nil || s.parent.Err() != nil)
	if wants {
		s.step("Ask")
	} else {
		s.step("Stop")
	}
	return wants
}

// step records a step of models/stream. A normal build has nothing of it.
func (s *stream[T, R]) step(action string) {
	if trace.On {
		trace.Step(s, action, nil)
	}
}

// next waits for the next result in order. It reports false at the end of the
// stream. An error is the last thing that next returns.
func (s *stream[T, R]) next() (val R, more bool, err error) {
	if t, ok := s.queue.pop(); ok {
		s.step("Pop")
		val, err = t.Wait()
		s.step("Release") // before the token is free, so that TakeToken comes after it
		<-s.room
	} else if err = s.end; err == nil {
		s.step("Complete")
		return val, false, nil
	}
	if err == nil {
		s.read++
		return val, true, nil
	}
	// The reader stops at the first failure, so own is this call or a later one.
	if ctx := s.group.Context(); s.own.Load() != int64(s.read)+1 && core.MeaningOf(ctx, err) == core.Echo {
		switch cause := context.Cause(ctx); {
		case core.MeaningOf(s.parent, cause) == core.NewPanic:
			err = cause // the call was cut short by the panic, so it has no result
		case s.parent.Err() != nil:
			err = core.CanceledAs(s.parent, err)
		}
	}
	s.step("Show")
	s.shown = err
	var zero R
	return zero, true, err
}

// leave cancels what still runs, waits for it, and reports the panics that the
// reader did not get. It runs also when the loop body panics or exits.
func (s *stream[T, R]) leave() {
	s.group.Cancel(errStreamEnded)
	err := s.group.Finish(nil)
	core.ReportEach(s.parent, s.group.Hook(), func(yield func(*core.PanicError) bool) {
		for p := range core.NewPanics(s.parent, err) {
			if !errors.Is(s.shown, p) && !yield(p) {
				return
			}
		}
	})
}

// fifo is a queue without a limit of its own. A channel would need the limit of
// the stream as its capacity, and reserve all of that memory at the start.
type fifo[T any] struct {
	mu     sync.Mutex
	filled sync.Cond // an item came, or close
	items  []T
	closed bool
}

func (q *fifo[T]) push(item T) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.items = append(q.items, item)
	q.filled.Signal()
}

func (q *fifo[T]) close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	q.filled.Signal()
}

// pop waits for an item. It reports false if the queue is empty and closed.
func (q *fifo[T]) pop() (item T, ok bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.items) == 0 {
		if q.closed {
			return item, false
		}
		q.filled.Wait()
	}
	item = q.items[0]
	clear(q.items[:1]) // do not keep it
	q.items = q.items[1:]
	return item, true
}
