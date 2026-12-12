package bench

import (
	"context"
	"testing"

	"github.com/leonardomso/tick"
	"github.com/sourcegraph/conc/panics"
	cpool "github.com/sourcegraph/conc/pool"
)

func BenchmarkCollect1000(b *testing.B) {
	b.Run("conc-result-pool", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			p := cpool.NewWithResults[int]().WithMaxGoroutines(limit).WithContext(b.Context()).WithCancelOnError()
			for n := range 1000 {
				p.Go(func(ctx context.Context) (int, error) { return square(ctx, n) })
			}
			_, _ = p.Wait()
		}
	})
	b.Run("tick-collect", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = tick.Collect(b.Context(), limit, func(_ context.Context, c *tick.Collector[int]) error {
				for n := range 1000 {
					c.Go("square", func(ctx context.Context) (int, error) { return square(ctx, n) })
				}
				return nil
			})
		}
	})
}

func BenchmarkTry(b *testing.B) {
	b.Run("conc-try", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = panics.Try(work)
		}
	})
	b.Run("tick-try", func(b *testing.B) {
		b.ReportAllocs()
		ctx := context.Background()
		for b.Loop() {
			_, _ = tick.Try(ctx, "work", number)
		}
	})
}
