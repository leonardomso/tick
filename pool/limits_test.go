package pool_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/trace"
	"github.com/leonardomso/tick/pool"
)

func TestPoolWithoutALimit(t *testing.T) {
	check.Bubble(t, "runs each task at once", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: int(tick.NoLimit)})
		const n = 5000
		end := make(chan struct{})
		for range n {
			_, err := p.TryGo(t.Context(), func(context.Context) (int, error) { <-end; return 1, nil })
			check.Nil(t, err)
		}
		synctest.Wait()
		wantStats(t, p, pool.Stats{Running: n, Accepted: n})
		close(end)
		check.Shutdown(t, p)
		wantStats(t, p, pool.Stats{Completed: n, Accepted: n})
	})

	check.Bubble(t, "keeps the order of a key", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: int(tick.NoLimit), Queue: int(tick.NoLimit)})
		last := -1
		for i := range 500 {
			p.GoKey(t.Context(), "k", func(context.Context) (int, error) {
				if i != last+1 {
					t.Errorf("%d ran after %d", i, last)
				}
				last = i
				return i, nil
			})
		}
		check.Shutdown(t, p)
		wantStats(t, p, pool.Stats{Completed: 500, Accepted: 500})
	})

	check.Bubble(t, "cancels all of them in a Shutdown", func(t *testing.T) {
		if trace.On {
			t.Skip("a Shutdown records one step for each worker of the limit")
		}
		p := pool.New("p", pool.Policy{Workers: int(tick.NoLimit)})
		for range 100 {
			p.Go(context.Background(), check.UntilCanceled)
			ctx, cancel := context.WithCancel(t.Context())
			t.Cleanup(cancel)
			p.Go(ctx, check.UntilCanceled)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		check.Is(t, p.Shutdown(ctx), context.DeadlineExceeded)
		check.Elapsed(t, start, time.Second)
		wantStats(t, p, pool.Stats{Failed: 200, Accepted: 200})
	})
}

// A pool uses few workers again and again, whatever its limit is.
func TestPoolReusesItsWorkers(t *testing.T) {
	if trace.On {
		t.Skip("each recorded step allocates")
	}
	check.Bubble(t, "one after the other", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1 << 30, Queue: 1})
		perTask := testing.AllocsPerRun(1000, func() { _, _ = p.Go(context.Background(), check.Value(1)).Wait() })
		if perTask > 4 {
			t.Errorf("%v allocations for each task", perTask)
		}
		check.Shutdown(t, p)
	})
}

func TestStatsCountEachCall(t *testing.T) {
	check.Bubble(t, "once", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		end := make(chan struct{})
		p.Go(context.Background(), func(context.Context) (int, error) { <-end; return 0, check.ErrBoom })
		synctest.Wait()
		p.Go(context.Background(), check.Value(1))
		wantStats(t, p, pool.Stats{Running: 1, Queued: 1, Accepted: 2})

		_, err := p.TryGo(context.Background(), check.Value(1)) // full
		check.Is(t, err, pool.ErrFull)
		_, err = p.TryGoKey(context.Background(), 1, check.Value(1)) // full
		check.Is(t, err, pool.ErrFull)
		ended, cancel := context.WithCancel(t.Context())
		cancel()
		_, err = p.Go(ended, check.Value(1)).Wait() // the context has ended
		check.Is(t, err, context.Canceled)
		later, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err = p.Go(later, check.Value(1)).Wait() // the context ends in the wait for a place
		check.Is(t, err, context.DeadlineExceeded)
		wantStats(t, p, pool.Stats{Running: 1, Queued: 1, Accepted: 2, Refused: 4})

		close(end)
		check.Shutdown(t, p)
		_, err = p.Go(context.Background(), check.Value(1)).Wait() // closed
		check.Is(t, err, pool.ErrClosed)
		wantStats(t, p, pool.Stats{Accepted: 2, Completed: 1, Failed: 1, Refused: 5})
	})
}
