package bench

import (
	"context"
	"errors"
	"fmt"

	"github.com/leonardomso/tick"
	"github.com/sourcegraph/conc"
	"github.com/sourcegraph/conc/iter"
	cpool "github.com/sourcegraph/conc/pool"
	cstream "github.com/sourcegraph/conc/stream"
)

// The code of docs/from-conc.md: the same work with conc, and then with tick.

var errMissing = errors.New("missing")

func length(_ context.Context, s string) (int, error) {
	if s == "" {
		return 0, errMissing
	}
	return len(s), nil
}

func Example_waitGroup() {
	ctx := context.Background()
	load := func() {
		fmt.Println("loaded")
	}

	var wg conc.WaitGroup
	wg.Go(load)
	wg.Wait()

	loadTask := func(context.Context) (tick.None, error) {
		load()
		return tick.None{}, nil
	}

	loadAll := func(_ context.Context, g *tick.Group) (tick.None, error) {
		g.Go("load", loadTask)
		return tick.None{}, nil
	}

	_, err := tick.Run(ctx, tick.NoLimit, loadAll)

	fmt.Println(err)

	// Output:
	// loaded
	// loaded
	// <nil>
}

func Example_failFast() {
	ctx := context.Background()
	files := []string{"a", "bb"}

	p := cpool.NewWithResults[int]().
		WithContext(ctx).
		WithMaxGoroutines(4).
		WithFailFast()

	for _, file := range files {
		p.Go(func(ctx context.Context) (int, error) {
			return length(ctx, file)
		})
	}

	fmt.Println(p.Wait())

	measureFiles := func(_ context.Context, c *tick.Collector[int]) error {
		for _, file := range files {
			c.Go("length", func(ctx context.Context) (int, error) {
				return length(ctx, file)
			})
		}
		return nil
	}

	sizes, err := tick.Collect(ctx, 4, measureFiles)

	fmt.Println(sizes, err)

	// Output:
	// [1 2] <nil>
	// [1 2] <nil>
}

func Example_partialResults() {
	ctx := context.Background()
	files := []string{"a", "", "ccc"}

	// This version of conc loses the 3, see issue 156 of conc.
	p := cpool.NewWithResults[int]().
		WithContext(ctx).
		WithMaxGoroutines(4)

	for _, file := range files {
		p.Go(func(ctx context.Context) (int, error) {
			return length(ctx, file)
		})
	}

	fmt.Println(p.Wait())

	measureFiles := func(_ context.Context, c *tick.Collector[int]) error {
		for _, file := range files {
			c.Go("length", func(ctx context.Context) (int, error) {
				return length(ctx, file)
			})
		}
		return nil
	}

	results, err := tick.CollectAll(ctx, 4, measureFiles)

	for i, result := range results {
		if result.Err == nil {
			fmt.Println(files[i], result.Value)
		}
	}
	fmt.Println(err)

	// Output:
	// [1] missing
	// a 1
	// ccc 3
	// missing
}

func Example_inPlace() {
	ctx := context.Background()
	numbers := []int{1, 2, 3}

	iter.ForEach(numbers, func(n *int) {
		*n *= 2
	})
	fmt.Println(numbers)

	double := func(_ context.Context, i int) error {
		numbers[i] *= 2
		return nil
	}

	err := tick.ForEachIndex(ctx, tick.PerCPU(), "double", len(numbers), double)

	fmt.Println(numbers, err)

	// Output:
	// [2 4 6]
	// [4 8 12] <nil>
}

func Example_stream() {
	ctx := context.Background()
	files := []string{"a", "bb"}

	s := cstream.New().WithMaxGoroutines(4)

	for _, file := range files {
		s.Go(func() cstream.Callback {
			n, err := length(ctx, file)
			return func() {
				fmt.Println(n, err)
			}
		})
	}

	s.Wait()

	measureFiles := func(_ context.Context, s *tick.Pusher[int]) error {
		for _, file := range files {
			s.Go("length", func(ctx context.Context) (int, error) {
				return length(ctx, file)
			})
		}
		return nil
	}

	for n, err := range tick.StreamTasks(ctx, 4, measureFiles) {
		fmt.Println(n, err)
	}

	// Output:
	// 1 <nil>
	// 2 <nil>
	// 1 <nil>
	// 2 <nil>
}

func Example_panicAgain() {
	ctx := context.Background()
	defer func() {
		fmt.Println("recovered:", recover())
	}()

	_, err := tick.Try(ctx, "parse", func(context.Context) (int, error) {
		panic("bad input")
	})
	if p, ok := errors.AsType[*tick.PanicError](err); ok {
		panic(p)
	}

	// Output:
	// recovered: tick: task "parse" panicked: bad input
}
