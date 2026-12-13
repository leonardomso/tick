package item_test

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"testing"
	"testing/synctest"
	"time"
	"weak"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/group"
	"github.com/leonardomso/tick/internal/item"
)

func newQueue[T, R any](ctx context.Context, limit int, f func(context.Context, T) (R, error)) (*item.Queue[T, R], *group.Group) {
	g := group.New(ctx, limit, true)
	return item.NewQueue(ctx, g, limit, func(T, int) (string, int) { return "q", core.Single }, f), g
}

// A producer can push an item just after the context has ended. No worker comes for it
// then, so the reader must not wait for one.
func TestQueueRefusesLateItems(t *testing.T) {
	check.Bubble(t, "Push after the end of the context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		q, g := newQueue(ctx, 2, func(_ context.Context, n int) (int, error) { t.Error("ran"); return n, nil })
		cancel()
		done := make(chan struct{})
		go func() {
			defer close(done)
			for range 2 {
				out, ok := q.Next()
				if !ok {
					t.Error("the queue ended")
				}
				check.Is(t, out.Err, tick.ErrNotStarted)
				check.Is(t, out.Err, context.Canceled)
			}
			if _, ok := q.Next(); ok {
				t.Error("got a third result")
			}
		}()
		for i := range 2 {
			synctest.Wait() // the reader waits
			q.Push(i)
		}
		synctest.Wait()
		q.Close()
		<-done
		_ = g.Finish(nil)
	})
	check.Bubble(t, "Next after the end of the context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		q, g := newQueue(ctx, 1, func(_ context.Context, n int) (int, error) { return n, nil })
		cancel()
		q.Push(1)
		out, _ := q.Next()
		check.Is(t, out.Err, tick.ErrNotStarted)
		q.Close()
		_ = g.Finish(nil)
	})
}

// The producer can fail just after it has pushed an item that the context cut. That item
// is then the first failure.
func TestQueueByEndGivesTheFirstFailure(t *testing.T) {
	check.Bubble(t, "Push and Fail after the end of the context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		g := group.New(ctx, 2, false)
		label := func(_, index int) (string, int) { return "q", index }
		q := item.NewQueue(ctx, g, 2, label, func(_ context.Context, n int) (int, error) { t.Error("ran"); return n, nil })
		q.ByEnd = true
		cancel()
		done := make(chan struct{})
		go func() {
			defer close(done)
			if out, ok := q.Next(); !ok || !errors.Is(out.Err, tick.ErrNotStarted) {
				t.Errorf("got %v, %v, want the item that was cut", out, ok)
			}
		}()
		synctest.Wait() // the reader waits
		q.Push(0)
		q.Fail(check.ErrBoom)
		<-done
		check.Is(t, g.Finish(nil), check.ErrBoom)
	})
	check.Bubble(t, "Fail after an item that no worker takes", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		g := group.New(ctx, 1, false)
		label := func(int, int) (string, int) { return "q", core.Single }
		q := item.NewQueue(ctx, g, 1, label, func(_ context.Context, n int) (int, error) { t.Error("ran"); return n, nil })
		q.ByEnd = true
		cancel()
		q.Push(0)
		q.Fail(check.ErrBoom)
		if out, ok := q.Next(); ok {
			t.Errorf("got %v, want the end, because the failure came first", out)
		}
		check.Is(t, g.Finish(nil), check.ErrBoom)
	})
}

func TestQueueRunning(t *testing.T) {
	check.Bubble(t, "an item that the context cut does not run", func(t *testing.T) {
		for _, byEnd := range []bool{false, true} {
			ctx, cancel := context.WithCancel(t.Context())
			g := group.New(ctx, 2, !byEnd)
			label := func(_, index int) (string, int) {
				if index == item.Producer {
					return "producer", core.Single
				}
				return "q", index
			}
			q := item.NewQueue(ctx, g, 2, label, func(_ context.Context, n int) (int, error) { t.Error("ran"); return n, nil })
			q.ByEnd = byEnd
			cancel()
			q.Push(0)
			q.Push(0)
			_, _ = q.Next()
			if got := q.Running(); !slices.Equal(got, []string{"producer"}) {
				t.Errorf("got %q with ByEnd %v", got, byEnd)
			}
			q.Close()
			_ = g.Finish(nil)
		}
	})
}

// TestQueueKeepsNothing uses real time, because a fake clock does not run the garbage
// collector.
func TestQueueKeepsNothing(t *testing.T) {
	type big struct{ _ [1 << 16]byte }
	pointers := make([]weak.Pointer[big], 0, 16)
	q, g := newQueue(t.Context(), 8, func(_ context.Context, in *big) (*big, error) { runtime.KeepAlive(in); return new(big), nil })
	for range 8 {
		in := new(big)
		pointers = append(pointers, weak.Make(in))
		q.Push(in)
	}
	for range 8 {
		out, _ := q.Next()
		pointers = append(pointers, weak.Make(out.Val))
	}
	alive := len(pointers)
	for range 100 {
		runtime.GC() //nolint:revive // this is the test
		alive = 0
		for _, p := range pointers {
			if p.Value() != nil {
				alive++
			}
		}
		if alive == 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if alive > 0 {
		t.Errorf("%d items and results are alive after the reader got them", alive)
	}
	q.Close()
	check.Nil(t, g.Finish(nil))
}
