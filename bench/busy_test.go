package bench

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/pool"
	cpool "github.com/sourcegraph/conc/pool"
	"golang.org/x/sync/errgroup"
)

// The same work while other goroutines use all the CPUs, as in a busy server. A
// goroutine that yields then waits for all of them, so a scheduler that yields can be
// fast in the other benchmarks and slow here.

func BenchmarkBusy(b *testing.B) {
	for _, busy := range []time.Duration{50 * time.Microsecond, 20 * time.Millisecond} { // short requests, and work that never yields
		load := func(b *testing.B, f func(b *testing.B)) {
			b.Helper()
			var stop atomic.Bool
			var wg sync.WaitGroup
			for range 4 * runtime.GOMAXPROCS(0) {
				wg.Go(func() {
					for !stop.Load() {
						for start := time.Now(); time.Since(start) < busy; {
							_, _ = spin(nil, 1) //nolint:staticcheck // spin does not use it
						}
						runtime.Gosched()
					}
				})
			}
			b.ReportAllocs()
			b.ResetTimer()
			f(b)
			b.StopTimer()
			stop.Store(true)
			wg.Wait()
		}
		run := func(name string, f func(b *testing.B)) {
			b.Run(fmt.Sprintf("%v/%s", busy, name), func(b *testing.B) { load(b, f) })
		}
		run("errgroup-8", func(b *testing.B) {
			for b.Loop() {
				g, _ := errgroup.WithContext(b.Context())
				g.SetLimit(4)
				for range 8 {
					g.Go(func() error { work(); return nil })
				}
				_ = g.Wait()
			}
		})
		run("conc-8", func(b *testing.B) {
			for b.Loop() {
				p := cpool.New().WithMaxGoroutines(4).WithContext(b.Context()).WithCancelOnError()
				for range 8 {
					p.Go(func(context.Context) error { work(); return nil })
				}
				_ = p.Wait()
			}
		})
		run("tick-8", func(b *testing.B) {
			for b.Loop() {
				_, _ = tick.Run(b.Context(), 4, func(_ context.Context, g *tick.Group) (none, error) {
					for range 8 {
						g.Go("work", task)
					}
					return none{}, nil
				})
			}
		})
		run("tick-map", func(b *testing.B) {
			items := make([]int, 100)
			for b.Loop() {
				_, _ = tick.Map(b.Context(), 4, "square", items, square)
			}
		})
		callers := func(b *testing.B, wait func()) {
			b.Helper()
			b.SetParallelism(max(1, 16/runtime.GOMAXPROCS(0)))
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					wait()
				}
			})
		}
		run("tick-group-callers", func(b *testing.B) {
			_, _ = tick.Run(context.Background(), 4, func(_ context.Context, g *tick.Group) (none, error) {
				callers(b, func() { _, _ = g.Go("work", task).Wait() })
				return none{}, nil
			})
		})
		run("tick-pool-callers", func(b *testing.B) {
			p := pool.New("work", pool.Policy{Workers: 4, Queue: 1024})
			callers(b, func() { _, _ = p.Go(context.Background(), task).Wait() })
			_ = p.Shutdown(context.Background())
		})
	}
}
