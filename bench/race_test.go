package bench

import (
	"context"
	"fmt"
	"testing"

	"github.com/leonardomso/tick"
)

// The first success of several tasks. In this test all of them succeed at once,
// so only the start, the cancel and the wait cost time.

func BenchmarkRace(b *testing.B) {
	for _, n := range []int{2, 8} {
		tasks := make([]func(context.Context) (int, error), n)
		for i := range tasks {
			tasks[i] = number
		}
		b.Run(fmt.Sprintf("go%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, _ = plainRace(context.Background(), tasks)
			}
		})
		b.Run(fmt.Sprintf("tick%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, _ = tick.Race(context.Background(), limit, "race", tasks...)
			}
		})
	}
}

// plainRace cancels the other tasks after the first success, and waits for them.
func plainRace(ctx context.Context, tasks []func(context.Context) (int, error)) (int, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type result struct {
		val int
		err error
	}
	results := make(chan result, len(tasks))
	for _, task := range tasks {
		go func() {
			val, err := task(ctx)
			results <- result{val, err}
		}()
	}
	var first result
	won := false
	for range tasks {
		if r := <-results; !won {
			first, won = r, r.err == nil
			if won {
				cancel()
			}
		}
	}
	return first.val, first.err
}
