package item_test

import (
	"context"
	"runtime"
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
