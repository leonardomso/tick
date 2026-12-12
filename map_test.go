package tick_test

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

func TestMap(t *testing.T) {
	items := []int{5, 4, 3, 2, 1}

	check.Bubble(t, "keeps the order and the limit", func(t *testing.T) {
		start := time.Now()
		got, err := tick.Map(t.Context(), 5, "sleep", items, func(_ context.Context, n int) (int, error) {
			time.Sleep(time.Duration(n) * time.Second)
			return n * n, nil
		})
		check.Nil(t, err)
		if !slices.Equal(got, []int{25, 16, 9, 4, 1}) {
			t.Fatalf("got %v", got)
		}
		check.Elapsed(t, start, 5*time.Second)

		start = time.Now()
		_, err = tick.Map(t.Context(), 2, "sleep", items[:4], func(context.Context, int) (int, error) { time.Sleep(time.Second); return 0, nil })
		check.Nil(t, err)
		check.Elapsed(t, start, 2*time.Second)
	})

	check.Bubble(t, "a failure stops the rest", func(t *testing.T) {
		var calls atomic.Int64
		got, err := tick.Map(t.Context(), 1, "fail", items, func(_ context.Context, n int) (int, error) {
			if calls.Add(1) == 2 {
				return 0, check.ErrBoom
			}
			return n, nil
		})
		if err != check.ErrBoom || got != nil || calls.Load() != 2 {
			t.Fatalf("got %v, %v after %d calls", got, err, calls.Load())
		}
	})

	check.Bubble(t, "a panic names the item", func(t *testing.T) {
		_, err := tick.Map(t.Context(), 2, "fetch", items, func(_ context.Context, n int) (int, error) {
			if n == 2 {
				panic("p")
			}
			return n, nil
		})
		check.PanicError(t, err, "fetch[3]", "p")
	})

	check.Bubble(t, "Goexit is a failure", func(t *testing.T) {
		_, err := tick.Map(t.Context(), 2, "exit", items, func(context.Context, int) (int, error) { runtime.Goexit(); return 0, nil })
		check.Is(t, err, tick.ErrGoexit)
	})

	check.Bubble(t, "a cancel with items left is an error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		_, err := tick.Map(ctx, 1, "cancel", items, func(_ context.Context, n int) (int, error) { cancel(); return n, nil })
		check.Is(t, err, context.Canceled)
	})

	check.Bubble(t, "no items", func(t *testing.T) {
		got, err := tick.Map(t.Context(), 1, "none", nil, func(_ context.Context, n int) (int, error) { return n, nil })
		check.Nil(t, err)
		if got == nil || len(got) != 0 {
			t.Fatalf("got %v", got)
		}
	})
}

func TestMapWithEndedContext(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(check.ErrBoom)
	f := func(context.Context, int) (int, error) { t.Error("ran"); return 0, nil }
	check.Bubble(t, "says that nothing ran", func(t *testing.T) {
		_, err := tick.Map(ctx, 2, "m", []int{1, 2}, f)
		check.Is(t, err, tick.ErrNotStarted)
		check.Is(t, err, context.Canceled)
		check.Is(t, err, check.ErrBoom)
	})
	check.Bubble(t, "is fine without items", func(t *testing.T) {
		_, err := tick.Map(ctx, 2, "m", nil, f)
		check.Nil(t, err)
	})
}

func ExampleMap() {
	lengths, err := tick.Map(context.Background(), 4, "length", []string{"one", "three"},
		func(_ context.Context, s string) (int, error) { return len(s), nil })
	fmt.Println(lengths, err)
	// Output: [3 5] <nil>
}
