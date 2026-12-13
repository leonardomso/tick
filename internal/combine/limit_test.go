package combine_test

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/batch"
	"github.com/leonardomso/tick/internal/check"
)

// functions has every function that takes a Limit, except the streams. Each one runs f
// n times.
func functions() map[string]func(ctx context.Context, limit tick.Limit, n int, f func(context.Context) (int, error)) error {
	type task = func(context.Context) (int, error)
	body := func(n int, f task) func(context.Context, *tick.Group) (int, error) {
		return func(_ context.Context, g *tick.Group) (int, error) {
			for range n {
				g.Go("t", f)
			}
			return 0, nil
		}
	}
	collect := func(n int, f task) func(context.Context, *tick.Collector[int]) error {
		return func(_ context.Context, c *tick.Collector[int]) error {
			for range n {
				c.Go("t", f)
			}
			return nil
		}
	}
	item := func(f task) func(context.Context, int) (int, error) {
		return func(ctx context.Context, _ int) (int, error) { return f(ctx) }
	}
	each := func(f task) func(context.Context, int) error {
		return func(ctx context.Context, _ int) error { _, err := f(ctx); return err }
	}
	return map[string]func(context.Context, tick.Limit, int, task) error{
		"Run": func(ctx context.Context, limit tick.Limit, n int, f task) error {
			_, err := tick.Run(ctx, limit, body(n, f))
			return err
		},
		"RunAll": func(ctx context.Context, limit tick.Limit, n int, f task) error {
			_, err := tick.RunAll(ctx, limit, body(n, f))
			return err
		},
		"Collect": func(ctx context.Context, limit tick.Limit, n int, f task) error {
			_, err := tick.Collect(ctx, limit, collect(n, f))
			return err
		},
		"CollectAll": func(ctx context.Context, limit tick.Limit, n int, f task) error {
			_, err := tick.CollectAll(ctx, limit, collect(n, f))
			return err
		},
		"Map": func(ctx context.Context, limit tick.Limit, n int, f task) error {
			_, err := tick.Map(ctx, limit, "t", make([]int, n), item(f))
			return err
		},
		"MapAll": func(ctx context.Context, limit tick.Limit, n int, f task) error {
			_, err := tick.MapAll(ctx, limit, "t", make([]int, n), item(f))
			return err
		},
		"ForEach": func(ctx context.Context, limit tick.Limit, n int, f task) error {
			return tick.ForEach(ctx, limit, "t", make([]int, n), each(f))
		},
		"ForEachIndex": func(ctx context.Context, limit tick.Limit, n int, f task) error {
			return tick.ForEachIndex(ctx, limit, "t", n, each(f))
		},
		"Race": func(ctx context.Context, limit tick.Limit, n int, f task) error {
			_, err := tick.Race(ctx, limit, "t", slices.Repeat([]task{f}, n)...)
			return err
		},
		"batch.New": func(ctx context.Context, limit tick.Limit, n int, f task) error {
			b := batch.New("t", func(ctx context.Context, items []int) ([]int, error) {
				_, err := f(ctx)
				return items, err
			}, batch.Policy{MaxSize: 1, Limit: limit})
			var wg sync.WaitGroup
			for range n {
				wg.Go(func() { _, _ = b.Do(ctx, 1) })
			}
			wg.Wait()
			return b.Shutdown(ctx)
		},
	}
}

func TestNoLimit(t *testing.T) {
	const tasks = 300
	for name, run := range functions() {
		check.Bubble(t, name+" runs all the tasks at once", func(t *testing.T) {
			start := time.Now()
			check.Nil(t, run(t.Context(), tick.NoLimit, tasks, check.After(time.Second)))
			check.Elapsed(t, start, time.Second)
		})
		t.Run(name+" needs no memory for the limit", func(t *testing.T) {
			cost := func(limit tick.Limit) float64 {
				return testing.AllocsPerRun(100, func() {
					if err := run(context.Background(), limit, 1, check.Value(1)); err != nil {
						t.Error(err)
					}
				})
			}
			if one, none := cost(1), cost(tick.NoLimit); none > one+1 {
				t.Errorf("%v allocations, and %v with a limit of 1", none, one)
			}
		})
	}
}

func TestNoLimitInAStream(t *testing.T) {
	inputs := func(yield func(int) bool) { yield(1) }
	for name, call := range map[string]func(tick.Limit){
		"Stream": func(limit tick.Limit) {
			tick.Stream(t.Context(), limit, "t", inputs, func(context.Context, int) (int, error) { return 0, nil })
		},
		"StreamUnordered": func(limit tick.Limit) {
			tick.StreamUnordered(t.Context(), limit, "t", inputs, func(context.Context, int) (int, error) { return 0, nil })
		},
		"StreamTasks": func(limit tick.Limit) {
			tick.StreamTasks(t.Context(), limit, func(context.Context, *tick.Pusher[int]) error { return nil })
		},
	} {
		t.Run(name, func(t *testing.T) {
			call(math.MaxInt - 1)
			check.Panics(t, func() { call(0) })
			defer func() {
				if text := fmt.Sprint(recover()); !strings.Contains(text, "NoLimit") {
					t.Errorf("got the panic %q, which does not name NoLimit", text)
				}
			}()
			call(tick.NoLimit)
		})
	}
}

func TestPerCPU(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(0))
	for _, n := range []int{1, 3} { // it reads the number at each call
		runtime.GOMAXPROCS(n)
		if got := tick.PerCPU(); got != tick.Limit(n) {
			t.Errorf("got %d, want %d", got, n)
		}
	}
}
