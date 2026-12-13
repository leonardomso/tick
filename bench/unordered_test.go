package bench

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	cstream "github.com/sourcegraph/conc/stream"
)

// The results of a sequence, one by one. Only tick-unordered and go give them in the
// order in which the calls end.

func benchmarkResults(b *testing.B, items []int, f func(context.Context, int) (int, error)) {
	b.Helper()
	b.Run("go", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			plainResults(b.Context(), items, f)
		}
	})
	b.Run("conc-stream", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			s := cstream.New().WithMaxGoroutines(limit)
			for _, n := range items {
				s.Go(func() cstream.Callback {
					v, _ := f(b.Context(), n)
					return func() { sink.Add(int64(v)) }
				})
			}
			s.Wait()
		}
	})
	stream := tick.Stream[int, int]
	for _, name := range []string{"tick-stream", "tick-unordered"} {
		if name == "tick-unordered" {
			stream = tick.StreamUnordered[int, int]
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				for v, err := range stream(b.Context(), limit, "result", slices.Values(items), f) {
					if err != nil {
						b.Fatal(err)
					}
					sink.Add(int64(v))
				}
			}
		})
	}
}

// plainResults has a goroutine for each worker, which send their results on one channel.
func plainResults(ctx context.Context, items []int, f func(context.Context, int) (int, error)) {
	jobs, results := make(chan int), make(chan int)
	var wg sync.WaitGroup
	for range limit {
		wg.Go(func() {
			for n := range jobs {
				v, _ := f(ctx, n)
				results <- v
			}
		})
	}
	go func() {
		for _, n := range items {
			jobs <- n
		}
		close(jobs)
		wg.Wait()
		close(results)
	}()
	for v := range results {
		sink.Add(int64(v))
	}
}

// A thousand tiny items.

func BenchmarkUnordered1000(b *testing.B) { benchmarkResults(b, make([]int, 1000), square) }

// 200 items, of which one in ten waits for a millisecond.

func BenchmarkUnorderedMixed200(b *testing.B) {
	items := make([]int, 200)
	for i := range items {
		items[i] = i
	}
	benchmarkResults(b, items, func(_ context.Context, n int) (int, error) {
		if n%10 == 0 {
			time.Sleep(time.Millisecond)
		}
		return n, nil
	})
}
