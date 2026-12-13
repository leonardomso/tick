package bench

import (
	"context"
	"testing"

	"github.com/leonardomso/tick"
	"github.com/sourcegraph/conc/iter"
	cpool "github.com/sourcegraph/conc/pool"
	cstream "github.com/sourcegraph/conc/stream"
)

// A thousand tiny items without a result.

func BenchmarkForEach1000(b *testing.B) {
	items := make([]int, 1000)
	b.Run("conc-iter", func(b *testing.B) {
		b.ReportAllocs()
		it := iter.Iterator[int]{MaxGoroutines: limit}
		for b.Loop() {
			it.ForEach(items, func(n *int) { *n++ })
		}
	})
	b.Run("tick-foreach", func(b *testing.B) {
		b.ReportAllocs()
		pointers := make([]*int, len(items)) // to do the same work as conc
		for i := range items {
			pointers[i] = &items[i]
		}
		for b.Loop() {
			_ = tick.ForEach(b.Context(), limit, "add", pointers, func(_ context.Context, n *int) error { *n++; return nil })
		}
	})
	b.Run("tick-foreachindex", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = tick.ForEachIndex(b.Context(), limit, "add", len(items), func(_ context.Context, i int) error { items[i]++; return nil })
		}
	})
}

// A thousand tiny items, of which every result and every error counts.

func BenchmarkMapAll1000(b *testing.B) {
	items := make([]int, 1000)
	b.Run("conc-pool", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			p := cpool.NewWithResults[int]().WithMaxGoroutines(limit).WithContext(b.Context()).WithCollectErrored()
			for _, n := range items {
				p.Go(func(ctx context.Context) (int, error) { return square(ctx, n) })
			}
			_, _ = p.Wait()
		}
	})
	b.Run("tick-mapall", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = tick.MapAll(b.Context(), limit, "square", items, square)
		}
	})
}

// A thousand tiny tasks, with the results in order.

func BenchmarkStreamTasks1000(b *testing.B) {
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
	b.Run("tick-stream-tasks", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			for v, err := range tick.StreamTasks(b.Context(), limit, func(_ context.Context, s *tick.Pusher[int]) error {
				for _, n := range items {
					s.Go("square", func(ctx context.Context) (int, error) { return square(ctx, n) })
				}
				return nil
			}) {
				if err != nil {
					b.Fatal(err)
				}
				sink.Add(int64(v))
			}
		}
	})
}
