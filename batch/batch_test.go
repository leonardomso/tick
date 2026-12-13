package batch_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/batch"
	"github.com/leonardomso/tick/internal/check"
)

func TestBatcher(t *testing.T) {
	// double records the batches it receives.
	type recorder struct {
		mu      sync.Mutex
		batches [][]int
	}
	double := func(r *recorder, d time.Duration) func(context.Context, []int) ([]int, error) {
		return func(_ context.Context, items []int) ([]int, error) {
			r.mu.Lock()
			r.batches = append(r.batches, slices.Sorted(slices.Values(items)))
			r.mu.Unlock()
			time.Sleep(d)
			out := make([]int, len(items))
			for i, n := range items {
				out[i] = 2 * n
			}
			return out, nil
		}
	}
	// do calls Do for each item at the same time and checks the results.
	do := func(t *testing.T, b *batch.Batcher[int, int], items ...int) *sync.WaitGroup {
		var wg sync.WaitGroup
		for _, n := range items {
			wg.Go(func() {
				if got, err := b.Do(t.Context(), n); got != 2*n || err != nil {
					t.Errorf("Do(%d) = %d, %v", n, got, err)
				}
			})
		}
		synctest.Wait()
		return &wg
	}

	check.Bubble(t, "starts after MaxWait", func(t *testing.T) {
		var r recorder
		b := batch.New("b", double(&r, 0), batch.Policy{MaxSize: 100, MaxWait: time.Second, Limit: 1})
		defer check.Shutdown(t, b)
		for range 2 {
			start := time.Now()
			do(t, b, 1, 2, 3).Wait()
			check.Elapsed(t, start, time.Second)
		}
		if len(r.batches) != 2 || !slices.Equal(r.batches[0], []int{1, 2, 3}) {
			t.Fatalf("got %v", r.batches)
		}
	})

	check.Bubble(t, "starts at MaxSize", func(t *testing.T) {
		var r recorder
		b := batch.New("b", double(&r, 0), batch.Policy{MaxSize: 2, MaxWait: time.Hour, Limit: 4})
		defer check.Shutdown(t, b)
		start := time.Now()
		do(t, b, 1, 2, 3, 4).Wait()
		check.Elapsed(t, start, 0)
		if len(r.batches) != 2 {
			t.Fatalf("got %v", r.batches)
		}
	})

	check.Bubble(t, "keeps the limit, and a batch that waits for it still grows", func(t *testing.T) {
		var r recorder
		b := batch.New("b", double(&r, time.Second), batch.Policy{MaxSize: 10, Limit: 1})
		defer check.Shutdown(t, b)
		start := time.Now()
		first := do(t, b, 1)
		second := do(t, b, 2)
		third := do(t, b, 3, 4)
		first.Wait()
		second.Wait()
		third.Wait()
		check.Elapsed(t, start, 2*time.Second)
		if len(r.batches) != 2 || !slices.Equal(r.batches[1], []int{2, 3, 4}) {
			t.Fatalf("got %v", r.batches)
		}
	})

	check.Bubble(t, "leaves out an item that was canceled before the start", func(t *testing.T) {
		var r recorder
		b := batch.New("b", double(&r, 0), batch.Policy{MaxSize: 10, MaxWait: time.Minute, Limit: 1})
		defer check.Shutdown(t, b)
		ctx, cancel := context.WithCancel(t.Context())
		first := do(t, b, 1)
		go func() {
			_, err := b.Do(ctx, 2)
			check.Is(t, err, tick.ErrNotStarted)
			check.Is(t, err, context.Canceled)
		}()
		synctest.Wait()
		third := do(t, b, 3)
		cancel()
		first.Wait()
		third.Wait()
		if len(r.batches) != 1 || !slices.Equal(r.batches[0], []int{1, 3}) {
			t.Fatalf("got %v", r.batches)
		}
	})

	check.Bubble(t, "does not run for nobody", func(t *testing.T) {
		b := batch.New("b", func(context.Context, []int) ([]int, error) { t.Error("ran"); return nil, nil }, batch.Policy{
			MaxSize: 10,
			MaxWait: time.Minute,
			Limit:   1,
		})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := b.Do(ctx, 1)
		check.Is(t, err, tick.ErrNotStarted)
		check.Shutdown(t, b)
	})

	check.Bubble(t, "a caller can leave a running batch", func(t *testing.T) {
		var r recorder
		b := batch.New("b", double(&r, time.Minute), batch.Policy{MaxSize: 1, Limit: 1})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		_, err := b.Do(ctx, 1)
		check.Is(t, err, context.DeadlineExceeded)
		check.NotIs(t, err, tick.ErrNotStarted)
		check.Elapsed(t, start, time.Second)
		check.Shutdown(t, b)
		check.Elapsed(t, start, time.Minute)
	})

	check.Bubble(t, "gives every caller the failure", func(t *testing.T) {
		var r check.Reports
		for _, tt := range []struct {
			name  string
			f     func(context.Context, []int) ([]int, error)
			check func(error)
		}{
			{"error", func(context.Context, []int) ([]int, error) { return nil, check.ErrBoom }, func(err error) { check.Is(t, err, check.ErrBoom) }},
			{"panic", func(context.Context, []int) ([]int, error) { panic("p") }, func(err error) { check.PanicError(t, err, "b", "p") }},
			{"goexit", func(context.Context, []int) ([]int, error) { runtime.Goexit(); return nil, nil }, func(err error) {
				check.Is(t, err, tick.ErrGoexit)
			}},
			{"short", func(context.Context, []int) ([]int, error) { return []int{1}, nil }, func(err error) {
				if err == nil {
					t.Error("a missing result was not noticed")
				}
			}},
		} {
			b := batch.New("b", tt.f, batch.Policy{MaxSize: 2, MaxWait: time.Second, Limit: 1})
			ctx := tick.WithHook(t.Context(), r.Hook())
			var wg sync.WaitGroup
			for range 4 { // two batches: the second shows that the goroutine goes on
				wg.Go(func() { _, err := b.Do(ctx, 1); tt.check(err) })
			}
			wg.Wait()
			check.Shutdown(t, b)
		}
		if r.Count() != 2 {
			t.Fatalf("%d panics reported, want one for each batch", r.Count())
		}
	})

	for _, f := range []func(){
		func() { batch.New("b", double(nil, 0), batch.Policy{MaxSize: 0, Limit: 1}) },
		func() { batch.New("b", double(nil, 0), batch.Policy{MaxSize: 1, MaxWait: -1, Limit: 1}) },
		func() { batch.New("b", double(nil, 0), batch.Policy{MaxSize: 1, Limit: 0}) },
	} {
		check.Panics(t, f)
	}
}

func TestBatcherShutdown(t *testing.T) {
	echo := func(_ context.Context, items []int) ([]int, error) { return items, nil }

	check.Bubble(t, "runs the waiting items at once and refuses new ones", func(t *testing.T) {
		b := batch.New("b", echo, batch.Policy{MaxSize: 10, MaxWait: time.Hour, Limit: 1})
		start := time.Now()
		go func() {
			if v, err := b.Do(t.Context(), 5); v != 5 || err != nil {
				t.Errorf("got %d, %v", v, err)
			}
		}()
		synctest.Wait()
		check.Shutdown(t, b)
		check.Shutdown(t, b)
		check.Elapsed(t, start, 0)
		_, err := b.Do(t.Context(), 1)
		check.Is(t, err, batch.ErrClosed)
		check.Is(t, err, tick.ErrNotStarted)
	})

	check.Bubble(t, "cancels what is left when its context ends", func(t *testing.T) {
		b := batch.New("b", func(ctx context.Context, _ []int) ([]int, error) {
			<-ctx.Done()
			return nil, context.Cause(ctx)
		}, batch.Policy{MaxSize: 1, Limit: 1})
		errs := make([]error, 2)
		for i := range errs {
			go func() { _, errs[i] = b.Do(t.Context(), i) }()
			synctest.Wait()
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		check.Is(t, b.Shutdown(ctx), context.DeadlineExceeded)
		synctest.Wait()
		check.Is(t, errs[0], batch.ErrClosed)
		check.NotIs(t, errs[0], tick.ErrNotStarted)
		check.Is(t, errs[1], tick.ErrNotStarted)
	})

	check.Bubble(t, "answers every caller in a race", func(t *testing.T) {
		for i := range 300 {
			b := batch.New("b", echo, batch.Policy{MaxSize: 1 + i%5, MaxWait: time.Duration(i%3) * time.Second, Limit: tick.Limit(1 + i%2)})
			var wg sync.WaitGroup
			for n := range 20 {
				wg.Go(func() {
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					if n%7 == 0 {
						go cancel()
					}
					v, err := b.Do(ctx, n)
					if err == nil && v != n {
						t.Errorf("Do(%d) = %d", n, v)
					}
					if err != nil && !errors.Is(err, batch.ErrClosed) && !errors.Is(err, context.Canceled) {
						t.Errorf("got %v", err)
					}
				})
			}
			runtime.Gosched()
			check.Shutdown(t, b)
			wg.Wait()
		}
	})
}

func TestBatcherResultThatIsReady(t *testing.T) {
	check.Bubble(t, "wins over the end of the context", func(t *testing.T) {
		b := batch.New("b", func(_ context.Context, in []int) ([]int, error) { return slices.Clone(in), nil }, batch.Policy{MaxSize: 1, Limit: 1})
		for i := range 60 {
			got, err := b.Do(check.LateContext(t.Context()), i)
			check.Nil(t, err)
			if got != i {
				t.Fatalf("got %d, want %d", got, i)
			}
		}
		check.Nil(t, b.Shutdown(t.Context()))
	})
}

func TestBatcherTooManyResults(t *testing.T) {
	check.Bubble(t, "is an error", func(t *testing.T) {
		b := batch.New("b", func(_ context.Context, in []int) ([]int, error) { return append(slices.Clone(in), 0), nil }, batch.Policy{
			MaxSize: 1,
			Limit:   1,
		})
		_, err := b.Do(t.Context(), 1)
		if err == nil {
			t.Fatal("a batch that returns more results than items is not an error")
		}
		check.Nil(t, b.Shutdown(t.Context()))
	})
}

func TestHookInsideBatch(t *testing.T) {
	check.Bubble(t, "sees nested tasks", func(t *testing.T) {
		var inner atomic.Int64
		hook := &tick.Hook{TaskEnd: func(_ context.Context, task tick.TaskInfo, _ error) {
			if task.Name == "inner" {
				inner.Add(1)
			}
		}}
		b := batch.New("b", func(ctx context.Context, items []int) ([]int, error) {
			return tick.Map(ctx, 1, "inner", items, func(_ context.Context, n int) (int, error) { return n, nil })
		}, batch.Policy{MaxSize: 1, Limit: 1})
		defer check.Shutdown(t, b)
		_, err := b.Do(tick.WithHook(t.Context(), hook), 1)
		check.Nil(t, err)
		if inner.Load() != 1 {
			t.Fatalf("saw %d tasks", inner.Load())
		}
	})
}

func TestBatcherShutdownCutsOneBatch(t *testing.T) {
	for _, tt := range []struct {
		name string
		f    func(context.Context, []int) ([]int, error)
		cut  bool
	}{
		{"that finishes after the cancel is not cut", func(_ context.Context, n []int) ([]int, error) { return n, nil }, false},
		{"that returns the cause is cut", func(ctx context.Context, _ []int) ([]int, error) { return nil, context.Cause(ctx) }, true},
		{"that fails after the cancel is cut", func(context.Context, []int) ([]int, error) { return nil, check.ErrBoom }, true},
		{"that returns too few results is cut", func(context.Context, []int) ([]int, error) { return nil, nil }, true},
		{"that calls Goexit is cut", func(context.Context, []int) ([]int, error) { runtime.Goexit(); return nil, nil }, true},
	} {
		check.Bubble(t, tt.name, func(t *testing.T) {
			b := batch.New("b", func(ctx context.Context, n []int) ([]int, error) { <-ctx.Done(); return tt.f(ctx, n) }, batch.Policy{MaxSize: 1, Limit: 1})
			go func() { _, _ = b.Do(t.Context(), 1) }()
			synctest.Wait()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			err := b.Shutdown(ctx)
			again := b.Shutdown(t.Context()) // each call gives the same answer
			if !tt.cut {
				check.Nil(t, err)
				check.Nil(t, again)
				return
			}
			check.Is(t, err, context.DeadlineExceeded)
			if again == nil {
				t.Fatal("the second Shutdown does not report the cut")
			}
		})
	}
}

// One bad row does not fail the other rows of its batch.
func ExampleBatcher_Do() {
	ctx := context.Background()

	type saved struct {
		ID  int
		Err error
	}

	saveUsers := func(_ context.Context, names []string) ([]saved, error) {
		results := make([]saved, len(names))
		for i, name := range names {
			if name == "" {
				results[i].Err = errors.New("the name is empty")
				continue
			}
			results[i].ID = len(name)
		}
		return results, nil
	}
	batcher := batch.New("save-users", saveUsers, batch.Policy{
		MaxSize: 2,
		MaxWait: time.Minute,
		Limit:   1,
	})

	// Two callers, each with one name.
	names := []string{"Ada", ""}
	results, err := tick.Map(ctx, 2, "caller", names, batcher.Do)

	fmt.Println(results[0].ID, results[1].Err, err)
	fmt.Println(batcher.Shutdown(ctx))
	// Output:
	// 3 the name is empty <nil>
	// <nil>
}

func ExampleBatcher() {
	ctx := context.Background()

	// Your function writes all the names in one call.
	saveUsers := func(_ context.Context, names []string) ([]int, error) {
		ids := make([]int, len(names))
		for i, name := range names {
			ids[i] = len(name)
		}
		return ids, nil // one result for each name, in the same order
	}

	// When the program starts:
	batcher := batch.New("save-users", saveUsers, batch.Policy{
		MaxSize: 500,
		MaxWait: 2 * time.Millisecond,
		Limit:   4,
	})

	// In each request:
	id, err := batcher.Do(ctx, "Ada")
	fmt.Println(id, err)

	// When the program stops:
	stopCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	err = batcher.Shutdown(stopCtx)

	fmt.Println(err)
	// Output:
	// 3 <nil>
	// <nil>
}

// A caller has no time left, but it must know if its row was saved.
func ExamplePolicy() {
	ctx, cancel := context.WithCancel(context.Background())
	saveUsers := func(_ context.Context, names []string) ([]int, error) {
		cancel() // the caller has no more time, but the write goes on
		return make([]int, len(names)), nil
	}

	batcher := batch.New("save-users", saveUsers, batch.Policy{
		MaxSize:       500,
		MaxWait:       2 * time.Millisecond,
		Limit:         4,
		WaitForAnswer: true,
		Values:        batch.FirstCaller,
	})

	_, err := batcher.Do(ctx, "Ada")

	fmt.Println("saved:", err == nil)
	fmt.Println(batcher.Shutdown(context.Background()))
	// Output:
	// saved: true
	// <nil>
}
