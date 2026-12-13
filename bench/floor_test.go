package bench

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/guard"
	"github.com/leonardomso/tick/pool"
)

// The same work in plain Go: what a part of tick would cost without names,
// panics as errors, hooks and cancels. It is the floor that tick can reach.

func BenchmarkFloor(b *testing.B) {
	items := make([]int, 1000)
	b.Run("map1000", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			plainMap(b.Context(), items, make([]int, len(items)), square)
		}
	})
	b.Run("map-heavy100", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			plainMap(b.Context(), items[:100], make([]int, 100), spin)
		}
	})
	b.Run("stream1000", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			plainStream(b.Context(), items)
		}
	})
	b.Run("timeout", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
			_, _ = number(ctx)
			cancel()
		}
	})
	b.Run("hedge", func(b *testing.B) { // a context and a timer that does not fire
		b.ReportAllocs()
		for b.Loop() {
			ctx, cancel := context.WithCancel(context.Background())
			t := time.AfterFunc(time.Hour, func() { _, _ = number(ctx) })
			_, _ = number(ctx)
			t.Stop()
			cancel()
		}
	})
	b.Run("share", func(b *testing.B) { // a map, and a goroutine with a context
		b.ReportAllocs()
		var s plainShare
		s.calls = map[int]*plainCall{}
		for b.Loop() {
			_ = s.do(1)
		}
	})
	b.Run("queue", func(b *testing.B) { // a pool that is only a channel
		b.ReportAllocs()
		queue := make(chan func(context.Context) (int, error), 1024)
		var wg sync.WaitGroup
		for range limit {
			wg.Go(func() {
				for f := range queue {
					_, _ = f(context.Background())
				}
			})
		}
		for b.Loop() {
			queue <- number
		}
		close(queue)
		wg.Wait()
	})
}

// plainMap has one goroutine for each worker, and gives each one equal work.
func plainMap(ctx context.Context, items, out []int, f func(context.Context, int) (int, error)) {
	var wg sync.WaitGroup
	workers := min(limit, len(items))
	for w := range workers {
		wg.Go(func() {
			for i := w; i < len(items); i += workers {
				out[i], _ = f(ctx, items[i])
			}
		})
	}
	wg.Wait()
}

// plainStream sends each result through a channel of its own place in a ring.
func plainStream(ctx context.Context, items []int) {
	type job struct{ i, n int }
	jobs := make(chan job)
	var ring [limit]chan int
	for i := range ring {
		ring[i] = make(chan int, 1)
	}
	var wg sync.WaitGroup
	for range limit {
		wg.Go(func() {
			for j := range jobs {
				v, _ := square(ctx, j.n)
				ring[j.i%limit] <- v
			}
		})
	}
	wg.Go(func() {
		for i, n := range items {
			jobs <- job{i, n}
		}
		close(jobs)
	})
	for i := range items {
		sink.Add(int64(<-ring[i%limit]))
	}
	wg.Wait()
}

type plainCall struct {
	done chan struct{}
	val  int
}

type plainShare struct {
	mu    sync.Mutex
	calls map[int]*plainCall
}

func (s *plainShare) do(key int) int {
	s.mu.Lock()
	c := s.calls[key]
	if c == nil {
		ctx, cancel := context.WithCancel(context.Background())
		c = &plainCall{done: make(chan struct{})}
		s.calls[key] = c
		go func() {
			c.val, _ = number(ctx)
			s.mu.Lock()
			delete(s.calls, key)
			s.mu.Unlock()
			cancel()
			close(c.done)
		}()
	}
	s.mu.Unlock()
	<-c.done
	return c.val
}

// Many callers at once, where a lock costs the most.

func BenchmarkParallel(b *testing.B) {
	run := func(name string, f func(context.Context) (int, error)) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					_, _ = f(context.Background())
				}
			})
		})
	}
	var mu sync.Mutex
	run("mutex", func(ctx context.Context) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return number(ctx)
	})
	run("breaker", guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: time.Hour}).Wrap(number))
	run("rate-limiter", guard.NewRateLimiter(guard.RatePolicy{Count: 1_000_000_000, Per: time.Microsecond, Burst: 1}).Wrap(number))
	run("hedge", guard.Hedge(time.Hour, 2, number))
	run("share-same-key", func(ctx context.Context) (int, error) { return shared.Do(ctx, 1) })
	b.Run("pool", func(b *testing.B) {
		b.ReportAllocs()
		p := pool.New("p", pool.Policy{Workers: limit, Queue: 1024})
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				p.Go(context.Background(), number)
			}
		})
		_ = p.Shutdown(context.Background())
	})
	b.Run("group", func(b *testing.B) {
		b.ReportAllocs()
		_, _ = tick.Run(b.Context(), limit, func(_ context.Context, g *tick.Group) (none, error) {
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					g.Go("work", task)
				}
			})
			return none{}, nil
		})
	})
}
