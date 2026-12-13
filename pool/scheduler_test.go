package pool_test

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/pool"
)

// order is the order in which tasks started.
type order struct {
	mu   sync.Mutex
	list []string
}

// task returns a function that notes its start, and ends after d.
func (o *order) task(name string, d time.Duration) func(context.Context) (int, error) {
	return func(context.Context) (int, error) {
		o.mu.Lock()
		o.list = append(o.list, name)
		o.mu.Unlock()
		time.Sleep(d)
		return 1, nil
	}
}

func (o *order) want(t *testing.T, want ...string) {
	t.Helper()
	o.mu.Lock()
	defer o.mu.Unlock()
	if !slices.Equal(o.list, want) {
		t.Fatalf("started %q, want %q", o.list, want)
	}
}

func TestPoolOrder(t *testing.T) {
	check.Bubble(t, "the queue and the callers are served in order, without those who left", func(t *testing.T) {
		for queue := range 3 {
			p := pool.New("p", pool.Policy{Workers: 1, Queue: queue})
			var o order
			var want []string
			leave := func() {}
			for i := range 8 {
				name := strconv.Itoa(i)
				ctx := t.Context()
				if i == 5 {
					ctx, leave = context.WithCancel(ctx)
				} else {
					want = append(want, name)
				}
				go p.Go(ctx, o.task(name, time.Second))
				synctest.Wait()
			}
			statsWant(t, p, pool.Stats{Running: 1, Queued: queue})
			leave()
			time.Sleep(time.Minute)
			check.Shutdown(t, p)
			o.want(t, want...)
		}
	})
	check.Bubble(t, "a queue that grows stays in order", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1000})
		var o order
		want := make([]string, 500)
		for i := range want {
			name := strconv.Itoa(i)
			want[i] = name
			p.Go(t.Context(), o.task(name, 3*time.Second))
			time.Sleep(time.Second) // a task ends after each third one that comes
		}
		check.Shutdown(t, p)
		o.want(t, want...)
	})
	check.Bubble(t, "the last and the first caller can leave", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 0})
		var o order
		p.Go(t.Context(), o.task("running", time.Second))
		short, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		results := make(chan error, 3)
		for _, c := range []struct {
			name string
			ctx  context.Context
		}{{"first", short}, {"stays", t.Context()}, {"last", short}} {
			go func() { _, err := p.Go(c.ctx, o.task(c.name, 0)).Wait(); results <- err }()
			synctest.Wait()
		}
		for range 2 {
			err := <-results
			check.Is(t, err, context.DeadlineExceeded)
			check.Is(t, err, tick.ErrNotStarted)
		}
		check.Nil(t, <-results)
		check.Shutdown(t, p)
		o.want(t, "running", "stays")
	})
	check.Bubble(t, "a worker is free from the start", func(t *testing.T) {
		for range 100 {
			p := pool.New("p", pool.Policy{Workers: 2, Queue: 0})
			for range 2 {
				_, err := p.TryGo(t.Context(), check.After(time.Second))
				check.Nil(t, err)
			}
			_, err := p.TryGo(t.Context(), check.Value(1))
			check.Is(t, err, pool.ErrFull)
			check.Shutdown(t, p)
		}
	})
	check.Bubble(t, "each task gets a worker, also if the others never end", func(t *testing.T) {
		// The tiny tasks first, because the pool wakes fewer workers after them.
		for range 50 {
			p := pool.New("p", pool.Policy{Workers: 8, Queue: 64})
			for range 20 {
				p.Go(t.Context(), check.Value(1))
			}
			release := make(chan struct{})
			for range 8 {
				p.Go(t.Context(), func(context.Context) (int, error) { <-release; return 0, nil })
			}
			synctest.Wait()
			statsWant(t, p, pool.Stats{Running: 8, Completed: 20})
			close(release)
			check.Shutdown(t, p)
		}
	})
}
