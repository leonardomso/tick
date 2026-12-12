package tick

import (
	"context"
	"errors"
	"iter"
	"sync"
)

// errStreamEnded is the cause of the context of a stream that its reader has
// left.
var errStreamEnded = errors.New("tick: stream ended")

// Stream is like [Map] for a sequence of unknown length. Ranging over the
// result calls f for each item of items, at most limit at a time, and yields
// the results in the order of items.
//
// At most limit results are unread at any time, whether they are still being
// computed or wait to be yielded. Stream takes the next item from items only
// when there is room for its result, so a slow reader slows the input down and
// memory stays bounded, also for an endless sequence. A result that is ready
// and next in order is yielded even while items blocks before it gives its next
// item.
//
// Nothing starts before the range begins, and ranging again starts again from
// items. Each range has its own calls and its own limit.
//
// The first failure in order ends the stream: the results before it are
// yielded, then the zero value with the error, then nothing. The order is that
// of items, not of time. If item 5 fails while item 3 still runs, the reader
// first gets the result of item 3, or its error if it fails too, and only then
// the error of item 5. Calls that are earlier in order are never canceled by a
// failure that is later in order, so what the reader sees does not depend on
// timing. Items after the failure are not started, and the calls that already
// run are canceled when the stream ends.
//
// A panic in f, or in items, is different: it cancels the other calls at once.
// The reader gets it as the error, as a [PanicError] named name[i] after the
// results that come before it in order. A call that was only cut short by the
// panic has no result, so the panic is yielded in its place. A panic that the
// reader does not see, because it left the loop or met an earlier failure
// first, goes to the [Hook], as for a [Pool].
//
// Leaving the loop with break, a panic or [runtime.Goexit] cancels the calls
// and waits for them before the range returns. The wait includes items, which
// runs on a goroutine of its own: if it is blocked, the range returns only
// after it has returned. So items should end when ctx does.
//
// If ctx ends and cuts work short, the stream ends with an error that matches
// ctx.Err() and [context.Cause]. Work that was complete is not turned into an
// error: if items has no more items by then, the stream ends without one.
//
// The hook sees each item under name. Stream panics if limit is below 1, at the
// call and not later in the range.
func Stream[T, R any](ctx context.Context, limit Limit, name string, items iter.Seq[T], f func(context.Context, T) (R, error)) iter.Seq2[R, error] {
	limit.check()
	return func(yield func(R, error) bool) {
		s := &stream[T, R]{
			parent: ctx,
			// As in RunAll, a failure cancels nothing, and a panic everything.
			group: newGroup(ctx, int64(limit), true),
			name:  name,
			f:     f,
			room:  make(chan struct{}, limit),
		}
		s.queue.filled.L = &s.queue.mu
		defer s.leave()
		s.group.gate.enter() // the group then waits for the producer
		go s.produce(items)
		for {
			r, more, err := s.next()
			if !more || !yield(r, err) || err != nil {
				return
			}
		}
	}
}

// stream is one range over a [Stream]. The producer goroutine takes items from
// the sequence and starts a task of the group for each. The reader, which is
// the goroutine that ranges, waits for the tasks in the same order.
type stream[T, R any] struct {
	parent context.Context
	group  *Group // its context ends with parent, with a panic, or when the reader leaves
	name   string
	f      func(context.Context, T) (R, error)

	room  chan struct{}  // a token for each result that is unread
	queue fifo[*Task[R]] // the unread ones, in order; closed by the producer
	end   error          // how the producer ended; read it once queue is closed
	shown error          // the error that the reader yielded
}

// produce takes the items and starts their tasks. Its error, if any, comes after
// all the results. It is not a task of the group, because it must also run if
// ctx has already ended: only items knows whether any work was cut short.
func (s *stream[T, R]) produce(items iter.Seq[T]) {
	defer s.group.leave()
	issued := 0
	returned := false
	defer func() {
		if !returned {
			s.end = unreturned(label(s.name, issued), recover())
		}
		if s.end != nil {
			s.group.fail(s.end) // before close, so that the reader sees the cancel
		}
		s.queue.close()
	}()
	if s.wantsItem() {
		for item := range items {
			if s.group.ctx.Err() != nil {
				// A cut of the parent is an error. A panic or a reader that left
				// has its own way to end the stream.
				if s.parent.Err() != nil {
					s.end = notStarted(label(s.name, issued), canceled(s.parent))
				}
				break
			}
			if s.group.hasFailed() {
				break // while items was busy
			}
			s.queue.push(start(s.group, s.name, issued, func(ctx context.Context) (R, error) { return s.f(ctx, item) }))
			issued++
			if !s.wantsItem() {
				break
			}
		}
	}
	returned = true
}

// wantsItem waits until a new result has a place. It reports false if no more
// items are wanted. When the parent has ended it reports true without waiting:
// the next item, if there is one, is then the work that was cut short, and the
// stream must say so. Without an item the stream is complete.
func (s *stream[T, R]) wantsItem() bool {
	select {
	case s.room <- struct{}{}:
	case <-s.group.ctx.Done():
	}
	if s.group.hasFailed() {
		return false
	}
	return s.group.ctx.Err() == nil || s.parent.Err() != nil
}

// next waits for the next result in order. It reports false at the end of the
// stream. An error is the last thing that next returns.
func (s *stream[T, R]) next() (val R, more bool, err error) {
	if t, ok := s.queue.pop(); ok {
		val, err = t.Wait()
		<-s.room
	} else if err = s.end; err == nil {
		return val, false, nil
	}
	if err == nil {
		return val, true, nil
	}
	if ctx := s.group.ctx; echoes(ctx, err) {
		switch cause := context.Cause(ctx); {
		case panicked(s.parent, cause):
			err = cause // the call was cut short by the panic, so it has no result
		case s.parent.Err() != nil:
			err = canceledAs(s.parent, err)
		}
	}
	s.shown = err
	var zero R
	return zero, true, err
}

// leave cancels what still runs, waits for it, and reports the panics that the
// reader did not get. It runs also when the loop body panics or exits.
func (s *stream[T, R]) leave() {
	s.group.cancel(errStreamEnded)
	err := s.group.finish(nil)
	s.group.hook.reportEach(s.parent, func(yield func(*PanicError) bool) {
		for p := range newPanics(s.parent, err) {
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
