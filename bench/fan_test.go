package bench

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	cpool "github.com/sourcegraph/conc/pool"
)

// Tasks that are not tiny. A scheduler that wakes too few goroutines is fast with
// tiny tasks, and slow here.

func BenchmarkFan(b *testing.B) {
	const most = 16
	tasks := []struct {
		name string
		f    func(context.Context) (int, error)
	}{
		{"cpu", func(ctx context.Context) (int, error) { return spin(ctx, 1) }}, // about 30 us
		{"sleep", func(context.Context) (int, error) { time.Sleep(100 * time.Microsecond); return 1, nil }},
	}
	for _, task := range tasks {
		for _, n := range []int{16, 64} {
			b.Run(fmt.Sprintf("conc-%s%d", task.name, n), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					p := cpool.New().WithMaxGoroutines(most).WithContext(b.Context()).WithCancelOnError()
					for range n {
						p.Go(func(ctx context.Context) error { _, err := task.f(ctx); return err })
					}
					_ = p.Wait()
				}
			})
			b.Run(fmt.Sprintf("tick-%s%d", task.name, n), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					_, _ = tick.Run(b.Context(), most, func(_ context.Context, g *tick.Group) (none, error) {
						for range n {
							g.Go("work", task.f)
						}
						return none{}, nil
					})
				}
			})
		}
	}
}
