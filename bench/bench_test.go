// Package bench compares tick with conc, pond, errgroup and plain goroutines.
// It is a separate module, so that tick itself has no dependencies.
package bench

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alitto/pond/v2"
	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/batch"
	"github.com/leonardomso/tick/guard"
	"github.com/leonardomso/tick/pool"
	"github.com/leonardomso/tick/share"
	"github.com/sourcegraph/conc"
	"github.com/sourcegraph/conc/iter"
	cpool "github.com/sourcegraph/conc/pool"
	cstream "github.com/sourcegraph/conc/stream"
	"golang.org/x/sync/errgroup"
)

const limit = 16

type none = struct{}

var sink atomic.Int64

func work()                                        { sink.Add(1) }
func task(context.Context) (none, error)           { work(); return none{}, nil }
func number(context.Context) (int, error)          { work(); return 1, nil }
func square(_ context.Context, n int) (int, error) { return n * n, nil }

// spin is about 10us of CPU work.
func spin(_ context.Context, n int) (int, error) {
	for range 30_000 {
		n = n*31 + 7
	}
	return n, nil
}

// One tiny task in a group that stays open.

func BenchmarkOne(b *testing.B) {
	b.Run("go", func(b *testing.B) {
		b.ReportAllocs()
		var wg sync.WaitGroup
		for b.Loop() {
			wg.Go(work)
		}
		wg.Wait()
	})
	b.Run("errgroup", func(b *testing.B) {
		b.ReportAllocs()
		var g errgroup.Group
		g.SetLimit(limit)
		for b.Loop() {
			g.Go(func() error { work(); return nil })
		}
		_ = g.Wait()
	})
	b.Run("conc-pool", func(b *testing.B) {
		b.ReportAllocs()
		p := cpool.New().WithMaxGoroutines(limit)
		for b.Loop() {
			p.Go(work)
		}
		p.Wait()
	})
	b.Run("conc-context-pool", func(b *testing.B) { // the closest to tick: errors and a context
		b.ReportAllocs()
		p := cpool.New().WithMaxGoroutines(limit).WithContext(b.Context()).WithCancelOnError()
		for b.Loop() {
			p.Go(func(context.Context) error { work(); return nil })
		}
		_ = p.Wait()
	})
	b.Run("tick-group", func(b *testing.B) {
		b.ReportAllocs()
		_, _ = tick.Run(b.Context(), limit, func(g *tick.Group) (none, error) {
			for b.Loop() {
				g.Go("work", task)
			}
			return none{}, nil
		})
	})
}

// Start eight tasks and wait for them: the shape of most fan-outs.

func BenchmarkEight(b *testing.B) {
	b.Run("go", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(work)
			}
			wg.Wait()
		}
	})
	b.Run("errgroup", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			g, _ := errgroup.WithContext(b.Context())
			g.SetLimit(4)
			for range 8 {
				g.Go(func() error { work(); return nil })
			}
			_ = g.Wait()
		}
	})
	b.Run("conc-waitgroup", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var wg conc.WaitGroup
			for range 8 {
				wg.Go(work)
			}
			wg.Wait()
		}
	})
	b.Run("conc-context-pool", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			p := cpool.New().WithMaxGoroutines(4).WithContext(b.Context()).WithCancelOnError()
			for range 8 {
				p.Go(func(context.Context) error { work(); return nil })
			}
			_ = p.Wait()
		}
	})
	b.Run("pond-group", func(b *testing.B) {
		b.ReportAllocs()
		p := pond.NewPool(limit)
		for b.Loop() {
			g := p.NewGroup()
			for range 8 {
				g.Submit(work)
			}
			_ = g.Wait()
		}
		p.StopAndWait()
	})
	b.Run("tick-group", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = tick.Run(b.Context(), 4, func(g *tick.Group) (none, error) {
				for range 8 {
					g.Go("work", task)
				}
				return none{}, nil
			})
		}
	})
}

// A thousand tiny items, with the results in order.

func BenchmarkMap1000(b *testing.B) {
	items := make([]int, 1000)
	b.Run("errgroup", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			out := make([]int, len(items))
			g, ctx := errgroup.WithContext(b.Context())
			g.SetLimit(limit)
			for i, n := range items {
				g.Go(func() (err error) { out[i], err = square(ctx, n); return err })
			}
			_ = g.Wait()
		}
	})
	b.Run("conc-iter", func(b *testing.B) {
		b.ReportAllocs()
		m := iter.Mapper[int, int]{MaxGoroutines: limit}
		for b.Loop() {
			_, _ = m.MapErr(items, func(n *int) (int, error) { return square(context.Background(), *n) })
		}
	})
	b.Run("tick-map", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = tick.Map(b.Context(), limit, "square", items, square)
		}
	})
}

// A hundred items of about 10us of CPU work each: the cost of tick should not
// be visible here, and all processors should be busy.

func BenchmarkMapHeavy100(b *testing.B) {
	items := make([]int, 100)
	b.Run("conc-iter", func(b *testing.B) {
		b.ReportAllocs()
		m := iter.Mapper[int, int]{MaxGoroutines: limit}
		for b.Loop() {
			_, _ = m.MapErr(items, func(n *int) (int, error) { return spin(context.Background(), *n) })
		}
	})
	b.Run("tick-map", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = tick.Map(b.Context(), limit, "spin", items, spin)
		}
	})
}

// A thousand tiny items through an ordered stream.

func BenchmarkStream1000(b *testing.B) {
	items := make([]int, 1000)
	b.Run("conc-stream", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			s := cstream.New().WithMaxGoroutines(limit)
			for _, n := range items {
				s.Go(func() cstream.Callback {
					v, _ := square(context.Background(), n)
					return func() { sink.Add(int64(v)) }
				})
			}
			s.Wait()
		}
	})
	b.Run("tick-stream", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			for v, err := range tick.Stream(b.Context(), limit, "square", slices.Values(items), square) {
				if err != nil {
					b.Fatal(err)
				}
				sink.Add(int64(v))
			}
		}
	})
}

// What each wrapper adds to a call that does almost nothing.

func BenchmarkWrap(b *testing.B) {
	forever := guard.BreakerPolicy{Failures: 1, Cooldown: time.Hour}
	for _, w := range []struct {
		name string
		f    func(context.Context) (int, error)
	}{
		{"none", number},
		{"timeout", guard.Timeout(time.Hour, number)},
		{"retry", guard.Retry(guard.RetryPolicy{Attempts: 3}, number)},
		{"hedge", guard.Hedge(time.Hour, 2, number)},
		{"breaker", guard.NewBreaker(forever).Wrap(number)},
		{"rate-limiter", guard.NewRateLimiter(1_000_000_000, time.Nanosecond, 1).Wrap(number)},
		{"share", func(ctx context.Context) (int, error) { return shared.Do(ctx, 1) }},
	} {
		b.Run(w.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, _ = w.f(context.Background())
			}
		})
	}
}

var shared = share.New("number", func(ctx context.Context, _ int) (int, error) { return number(ctx) })

// One tiny task in a long-lived pool with a queue.

func BenchmarkPool(b *testing.B) {
	b.Run("pond-go", func(b *testing.B) { // no result
		b.ReportAllocs()
		p := pond.NewPool(limit, pond.WithQueueSize(1024))
		for b.Loop() {
			_ = p.Go(work)
		}
		p.StopAndWait()
	})
	b.Run("pond-submit", func(b *testing.B) { // with a task to wait for
		b.ReportAllocs()
		p := pond.NewPool(limit, pond.WithQueueSize(1024))
		for b.Loop() {
			p.Submit(work)
		}
		p.StopAndWait()
	})
	b.Run("pond-result", func(b *testing.B) { // typed result, as in tick
		b.ReportAllocs()
		p := pond.NewResultPool[int](limit, pond.WithQueueSize(1024))
		for b.Loop() {
			p.Submit(func() int { work(); return 1 })
		}
		p.StopAndWait()
	})
	for name, ctx := range map[string]context.Context{"tick": context.Background(), "tick-cancelable": b.Context()} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			p := pool.New("p", limit, 1024)
			for b.Loop() {
				p.Go(ctx, number)
			}
			_ = p.Shutdown(context.Background())
		})
	}
}

// Many callers share one connection that handles one request at a time and
// takes 100us for it, whatever its size.

func BenchmarkBatcher(b *testing.B) {
	const trip = 100 * time.Microsecond
	b.Run("one-by-one", func(b *testing.B) {
		b.ReportAllocs()
		b.SetParallelism(50)
		var conn sync.Mutex
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				conn.Lock()
				time.Sleep(trip)
				conn.Unlock()
			}
		})
	})
	save := func(_ context.Context, items []int) ([]int, error) { time.Sleep(trip); return items, nil }
	b.Run("tick", func(b *testing.B) {
		b.ReportAllocs()
		b.SetParallelism(50)
		bt := batch.New("save", save, 500, 0, 1)
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				_, _ = bt.Do(context.Background(), 1)
			}
		})
		_ = bt.Shutdown(context.Background())
	})
	b.Run("tick-overhead", func(b *testing.B) { // the batch itself is free
		b.ReportAllocs()
		b.SetParallelism(50)
		bt := batch.New("save", func(_ context.Context, items []int) ([]int, error) { return items, nil }, 500, 0, 1)
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				_, _ = bt.Do(context.Background(), 1)
			}
		})
		_ = bt.Shutdown(context.Background())
	})
}
