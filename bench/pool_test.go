package bench

import (
	"context"
	"io"
	"sync"
	"testing"

	"github.com/alitto/pond/v2"
	"github.com/leonardomso/tick/pool"
)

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
			p := pool.New("p", pool.Policy{Workers: limit, Queue: 1024})
			for b.Loop() {
				p.Go(ctx, number)
			}
			_ = p.Shutdown(context.Background())
		})
	}
}

// The same pool with other tasks and other callers.

func BenchmarkPoolUse(b *testing.B) {
	run := func(name string, queue int, once func(p *pool.Pool)) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			p := pool.New("p", pool.Policy{Workers: limit, Queue: queue})
			for b.Loop() {
				once(p)
			}
			_ = p.Shutdown(context.Background())
		})
	}
	ctx := context.Background()
	run("wait", 1024, func(p *pool.Pool) { _, _ = p.Go(ctx, number).Wait() }) // to a worker that sleeps, and back
	run("no-queue", 0, func(p *pool.Pool) { p.Go(ctx, number) })
	run("heavy", 1024, func(p *pool.Pool) { // about 10us of CPU work
		p.Go(ctx, func(ctx context.Context) (int, error) { return spin(ctx, 1) })
	})
	run("deep", 1024, func(p *pool.Pool) { // needs a large stack, as a handler that calls many layers
		_, _ = p.Go(ctx, func(context.Context) (int, error) { return deep(64), nil }).Wait()
	})
	fail := func(context.Context) (int, error) { return 0, io.EOF }
	run("fail", 1024, func(p *pool.Pool) { _, _ = p.Go(ctx, fail).Wait() })
	b.Run("parallel-wait", func(b *testing.B) {
		b.ReportAllocs()
		b.SetParallelism(16)
		p := pool.New("p", pool.Policy{Workers: limit, Queue: 1024})
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				_, _ = p.Go(ctx, number).Wait()
			}
		})
		_ = p.Shutdown(ctx)
	})
}

// deep uses about 16 KB of the stack for a depth of 64.
func deep(depth int) int {
	var frame [256]byte
	frame[depth] = byte(depth)
	if depth == 0 {
		return 0
	}
	return deep(depth-1) + int(frame[depth/2])
}

// The same tiny task with a key.

func BenchmarkPoolKey(b *testing.B) {
	run := func(name string, key func(i int) int) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			p := pool.New("p", pool.Policy{Workers: limit, Queue: 1024})
			for i := 0; b.Loop(); i++ {
				p.GoKey(context.Background(), key(i), number)
			}
			_ = p.Shutdown(context.Background())
		})
	}
	run("new", func(i int) int { return i })
	run("of-100", func(i int) int { return i % 100 })
	run("one", func(int) int { return 0 })
	b.Run("crowd", func(b *testing.B) { // a task without a key, while 10,000 callers wait for one key
		b.ReportAllocs()
		p := pool.New("p", pool.Policy{Workers: 2, Queue: 1})
		release := make(chan struct{})
		p.GoKey(context.Background(), 0, func(context.Context) (int, error) { <-release; return 0, nil })
		var callers sync.WaitGroup
		for range 10_000 {
			callers.Go(func() { p.GoKey(context.Background(), 0, number) })
		}
		for b.Loop() {
			_, _ = p.Go(context.Background(), number).Wait()
		}
		close(release)
		callers.Wait()
		_ = p.Shutdown(context.Background())
	})
}
