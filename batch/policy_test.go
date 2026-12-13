package batch_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/batch"
	"github.com/leonardomso/tick/internal/check"
)

func TestBatcherWaitForAnswer(t *testing.T) {
	double := func(items []int) []int {
		out := make([]int, len(items))
		for i, v := range items {
			out[i] = 2 * v
		}
		return out
	}
	// slow needs one second for each batch.
	slow := func(_ context.Context, items []int) ([]int, error) {
		time.Sleep(time.Second)
		return double(items), nil
	}
	policy := batch.Policy{MaxSize: 2, MaxWait: time.Minute, Limit: 1, WaitForAnswer: true}
	check.Bubble(t, "returns the result after the end of the context", func(t *testing.T) {
		b := batch.New("b", slow, batch.Policy{MaxSize: 1, Limit: 1, WaitForAnswer: true})
		defer check.Shutdown(t, b)
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		start := time.Now()
		v, err := b.Do(ctx, 4)
		check.Nil(t, err)
		check.Elapsed(t, start, time.Second)
		if v != 8 {
			t.Fatalf("got %d", v)
		}
	})
	check.Bubble(t, "returns the error of the batch, and not that of the context", func(t *testing.T) {
		b := batch.New("b", func(context.Context, []int) ([]int, error) { time.Sleep(time.Second); return nil, check.ErrBoom },
			batch.Policy{MaxSize: 1, Limit: 1, WaitForAnswer: true})
		defer check.Shutdown(t, b)
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		_, err := b.Do(ctx, 4)
		check.Is(t, err, check.ErrBoom)
		check.NotIs(t, err, context.DeadlineExceeded)
	})
	check.Bubble(t, "an item of a batch that has not started still leaves", func(t *testing.T) {
		var sizes []int
		b := batch.New("b", func(_ context.Context, items []int) ([]int, error) {
			sizes = append(sizes, len(items))
			return double(items), nil
		}, policy)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		_, err := b.Do(ctx, 1)
		check.Is(t, err, tick.ErrNotStarted)
		check.Is(t, err, context.DeadlineExceeded)
		check.Elapsed(t, start, time.Second)
		check.Nil(t, b.Shutdown(t.Context()))
		if len(sizes) != 0 {
			t.Fatalf("f ran for %v items", sizes)
		}
	})
	check.Bubble(t, "each caller gets its own item, also after another one left", func(t *testing.T) {
		b := batch.New("b", slow, batch.Policy{MaxSize: 3, MaxWait: time.Second, Limit: 1, WaitForAnswer: true})
		defer check.Shutdown(t, b)
		early, cancelEarly := context.WithCancel(t.Context())
		late, cancelLate := context.WithTimeout(t.Context(), 1500*time.Millisecond)
		defer cancelLate()
		gone := make(chan error)
		go func() { _, err := b.Do(early, 1); gone <- err }()
		synctest.Wait()
		cancelEarly()
		check.Is(t, <-gone, tick.ErrNotStarted)
		v, err := b.Do(late, 5)
		check.Nil(t, err)
		if v != 10 {
			t.Fatalf("got %d", v)
		}
	})
	check.Bubble(t, "Shutdown cancels the batch, and the caller gets the reason", func(t *testing.T) {
		b := batch.New("b", func(ctx context.Context, _ []int) ([]int, error) { <-ctx.Done(); return nil, context.Cause(ctx) },
			batch.Policy{MaxSize: 1, Limit: 1, WaitForAnswer: true})
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		got := make(chan error)
		go func() { _, err := b.Do(ctx, 1); got <- err }()
		time.Sleep(time.Second)
		end, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		check.Is(t, b.Shutdown(end), context.DeadlineExceeded)
		check.Is(t, <-got, batch.ErrClosed)
	})
	check.Bubble(t, "without it, the caller leaves at once", func(t *testing.T) {
		b := batch.New("b", slow, batch.Policy{MaxSize: 1, Limit: 1})
		defer check.Shutdown(t, b)
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		_, err := b.Do(ctx, 4)
		check.Is(t, err, context.DeadlineExceeded)
		check.NotIs(t, err, tick.ErrNotStarted)
	})
}

func TestBatcherValues(t *testing.T) {
	type key struct{}
	with := func(ctx context.Context, v string) context.Context { return context.WithValue(ctx, key{}, v) }
	// seen sends the value that each batch sees.
	seen := func(values batch.Values) (*batch.Batcher[int, int], chan any) {
		got := make(chan any, 9)
		return batch.New("b", func(ctx context.Context, items []int) ([]int, error) {
			got <- ctx.Value(key{})
			return items, nil
		}, batch.Policy{MaxSize: 3, MaxWait: time.Second, Limit: 1, Values: values}), got
	}
	check.Bubble(t, "none by default", func(t *testing.T) {
		b, got := seen(batch.NoValues)
		defer check.Shutdown(t, b)
		_, err := b.Do(with(t.Context(), "a"), 1)
		check.Nil(t, err)
		if v := <-got; v != nil {
			t.Fatalf("got %v", v)
		}
	})
	check.Bubble(t, "those of the first caller", func(t *testing.T) {
		b, got := seen(batch.FirstCaller)
		defer check.Shutdown(t, b)
		go func() { _, _ = b.Do(with(context.Background(), "a"), 1) }()
		synctest.Wait()
		_, err := b.Do(with(t.Context(), "b"), 2)
		check.Nil(t, err)
		if v := <-got; v != "a" {
			t.Fatalf("got %v", v)
		}
	})
	check.Bubble(t, "a caller that left gives neither its values nor its hook", func(t *testing.T) {
		b, got := seen(batch.FirstCaller)
		defer check.Shutdown(t, b)
		var first, second atomic.Int64
		hook := func(n *atomic.Int64) *tick.Hook {
			return &tick.Hook{TaskEnd: func(context.Context, tick.TaskInfo, error) { n.Add(1) }}
		}
		ctx, cancel := context.WithCancel(with(tick.WithHook(t.Context(), hook(&first)), "a"))
		go func() { _, _ = b.Do(ctx, 1) }()
		synctest.Wait()
		cancel()
		synctest.Wait()
		_, err := b.Do(with(tick.WithHook(t.Context(), hook(&second)), "b"), 2)
		check.Nil(t, err)
		if v := <-got; v != "b" || first.Load() != 0 || second.Load() != 1 {
			t.Fatalf("got %v, and the hooks saw %d and %d batches", v, first.Load(), second.Load())
		}
	})
	check.Bubble(t, "the end of the first caller does not end the batch", func(t *testing.T) {
		var ended error
		b := batch.New("b", func(ctx context.Context, items []int) ([]int, error) {
			time.Sleep(2 * time.Second)
			_, limited := ctx.Deadline()
			if limited {
				ended = errors.New("it has a deadline")
			}
			return items, errors.Join(ended, ctx.Err())
		}, batch.Policy{MaxSize: 1, Limit: 1, Values: batch.FirstCaller, WaitForAnswer: true})
		defer check.Shutdown(t, b)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := b.Do(ctx, 1)
		check.Nil(t, err)
	})
	check.Bubble(t, "Shutdown still cancels, and the cause is ErrClosed", func(t *testing.T) {
		b := batch.New("b", func(ctx context.Context, _ []int) ([]int, error) { <-ctx.Done(); return nil, context.Cause(ctx) },
			batch.Policy{MaxSize: 1, Limit: 1, Values: batch.FirstCaller})
		parent, cancel := context.WithCancel(t.Context())
		defer cancel()
		got := make(chan error)
		go func() { _, err := b.Do(parent, 1); got <- err }()
		synctest.Wait()
		end, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		check.Is(t, b.Shutdown(end), context.DeadlineExceeded)
		check.Is(t, <-got, batch.ErrClosed)
	})
	check.Panics(t, func() {
		batch.New("b", func(context.Context, []int) ([]int, error) { return nil, nil }, batch.Policy{MaxSize: 1, Limit: 1, Values: 9})
	})
	if !slices.Equal([]batch.Values{batch.NoValues, batch.FirstCaller}, []batch.Values{0, 1}) {
		t.Fatal("the constants changed")
	}
}
