// Package stream runs a function for each item of a sequence, and gives the results
// one by one.
package stream

import (
	"context"
	"errors"
	"iter"

	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/group"
	"github.com/leonardomso/tick/internal/item"
	"github.com/leonardomso/tick/internal/trace"
)

// errStreamEnded is the cause of the context of a stream that its reader has
// left.
var errStreamEnded = errors.New("tick: stream ended")

// New is tick.Stream.
func New[T, R any](ctx context.Context, limit int, name string, items iter.Seq[T], f func(context.Context, T) (R, error)) iter.Seq2[R, error] {
	core.CheckStreamLimit(limit)
	label := func(_ T, index int) (string, int) { return name, index }
	return func(yield func(R, error) bool) { begin(ctx, limit, false, label, f).run(name, items, yield) }
}

// Unordered is tick.StreamUnordered.
func Unordered[T, R any](ctx context.Context, limit int, name string, items iter.Seq[T], f func(context.Context, T) (R, error)) iter.Seq2[R, error] {
	core.CheckStreamLimit(limit)
	label := func(_ T, index int) (string, int) { return name, index }
	return func(yield func(R, error) bool) { begin(ctx, limit, true, label, f).run(name, items, yield) }
}

// stream is one range over a stream. The producer puts items in the queue. The reader,
// which is the goroutine that ranges, takes the results out of it. They have the order of
// the items, or with byEnd that in which the calls end.
type stream[T, R any] struct {
	parent context.Context
	group  *group.Group // its context ends with parent, with a panic (with byEnd, any failure), or when the reader leaves
	queue  *item.Queue[T, R]
	end    error // how the producer ended; read it once queue is closed
	ownEnd bool  // see item.Outcome.Own
	byEnd  bool  // the results have the order in which the calls end
	shown  error // the error that the reader yielded
}

// begin returns a stream whose group waits for the producer. The producer calls finish.
func begin[T, R any](
	ctx context.Context, limit int, byEnd bool, label func(T, int) (string, int), f func(context.Context, T) (R, error),
) *stream[T, R] {
	g := group.New(ctx, limit, !byEnd) // without byEnd, as in RunAll: a failure cancels nothing, and a panic everything
	g.Enter()
	q := item.NewQueue(ctx, g, limit, label, f)
	q.ByEnd = byEnd
	return &stream[T, R]{parent: ctx, byEnd: byEnd, group: g, queue: q}
}

// run is one range over items.
func (s *stream[T, R]) run(name string, items iter.Seq[T], yield func(R, error) bool) {
	defer s.leave()
	go s.produce(name, items)
	s.yieldAll(yield)
}

// finish ends the producer. Its error, if any, comes after all the results. If it is a
// panic, the group must already have it, so that the reader sees the cancel.
//
// With byEnd, the error comes after the results that are ready now, and the group gets it
// here.
func (s *stream[T, R]) finish(err error) {
	s.end = err
	if s.byEnd && err != nil {
		s.queue.Fail(err)
	} else {
		s.queue.Close()
	}
	s.group.Leave()
}

// produce takes the items. It is not a task of the group, because it must run even if
// ctx has already ended. Only items knows if there was more work to cut.
func (s *stream[T, R]) produce(name string, items iter.Seq[T]) {
	var end error
	issued, free := 0, 0
	returned := false
	defer func() {
		if !returned {
			end = core.Unreturned(core.Label(name, issued), recover())
			if !s.byEnd {
				s.group.Fail(end)
			}
		}
		s.finish(end)
	}()
	if s.wantsItem(free) {
		for it := range items {
			if s.group.Context().Err() != nil {
				// A cut of the parent is an error. A panic or a reader that left
				// has its own way to end the stream.
				if s.parent.Err() != nil {
					end = core.NotStarted(core.Label(name, issued), core.Canceled(s.parent))
				}
				s.step("Drop")
				break
			}
			var ok bool
			if free, ok = s.queue.Push(it); !ok {
				s.step("Drop")
				break // a call failed while items was busy
			}
			issued++
			if !s.wantsItem(free) {
				break
			}
		}
	}
	returned = true
}

// wantsItem waits until a new result has a place. It reports false if no more
// items are wanted. free is what Push returned.
//
// When the parent has ended, it reports true without waiting. If there is a
// next item, that item is the work that was cut, and the stream must say so. If
// there is none, the stream is complete.
func (s *stream[T, R]) wantsItem(free int) bool {
	ctx := s.group.Context()
	wants := (free > 0 || s.queue.Room(ctx)) && (ctx.Err() == nil || s.parent.Err() != nil)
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

// yieldAll gives the results to the loop body until there are no more, or until it
// leaves. An error is the last one.
func (s *stream[T, R]) yieldAll(yield func(R, error) bool) {
	for {
		out, ok := s.queue.Next()
		switch {
		case ok && out.Err == nil:
			if !yield(out.Val, nil) {
				return
			}
			continue
		case !ok && s.end == nil:
			s.step("Complete")
			return
		case !ok:
			out.Err, out.Own = s.end, s.ownEnd
		}
		s.shown = s.explain(out.Err, out.Own)
		s.step("Show")
		var zero R
		yield(zero, s.shown)
		return
	}
}

// explain returns the error for the reader. If err only repeats a cancel, that is the
// panic or the cancel behind it. own says that a call failed before any cancel, so its
// error is not such a repeat, also if it looks like one.
func (s *stream[T, R]) explain(err error, own bool) error {
	if s.byEnd {
		// No failure came before this one. So it can only repeat the end of the parent.
		if !own && core.MeaningOf(s.parent, err) == core.Echo {
			return core.CanceledAs(s.parent, err)
		}
		return err
	}
	ctx := s.group.Context()
	if own || core.MeaningOf(ctx, err) != core.Echo {
		return err
	}
	cause := context.Cause(ctx)
	switch {
	case core.MeaningOf(s.parent, cause) == core.NewPanic:
		// The call was cut short by the panic, so it has no result.
		return cause //nolint:wrapcheck // it is a PanicError of tick
	case s.parent.Err() != nil:
		return core.CanceledAs(s.parent, err)
	}
	return err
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
