package tick_test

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
)

func TestLoop(t *testing.T) {
	run := func(ctx context.Context, policy tick.RestartPolicy, f func(context.Context) error) error {
		_, err := tick.Run(ctx, 1, func(g *tick.Group) (none, error) {
			tick.Loop(g, "loop", policy, f)
			return none{}, nil
		})
		return err
	}

	bubble(t, "repeats until ErrStop", func(t *testing.T) {
		calls := 0
		err := run(t.Context(), tick.RestartPolicy{}, func(context.Context) error {
			if calls++; calls == 5 {
				return fmt.Errorf("enough: %w", tick.ErrStop)
			}
			return nil
		})
		wantNil(t, err)
		if calls != 5 {
			t.Fatalf("called %d times", calls)
		}
	})

	bubble(t, "a cancel is a normal end", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		wantNil(t, run(ctx, tick.RestartPolicy{}, func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }))
	})

	bubble(t, "restarts after a panic with a backoff, and reports it", func(t *testing.T) {
		var r reports
		calls := 0
		start := time.Now()
		policy := tick.RestartPolicy{MaxPanics: 2, Backoff: tick.Backoff{Min: time.Second}}
		err := run(tick.WithHook(t.Context(), r.hook()), policy, func(context.Context) error {
			if calls++; calls <= 2 {
				panic(calls)
			}
			return tick.ErrStop
		})
		wantNil(t, err)
		if r.count() != 2 || calls != 3 {
			t.Fatalf("%d reports, %d calls", r.count(), calls)
		}
		if d := time.Since(start); d < 1500*time.Millisecond || d > 3*time.Second {
			t.Fatalf("waited %v", d)
		}
	})

	bubble(t, "gives up after too many panics", func(t *testing.T) {
		var r reports
		calls := 0
		err := run(tick.WithHook(t.Context(), r.hook()), tick.RestartPolicy{MaxPanics: 2}, func(context.Context) error { calls++; panic("p") })
		wantPanicError(t, err, "loop", "p")
		if calls != 3 || r.count() != 2 {
			t.Fatalf("%d calls, %d reports", calls, r.count())
		}
	})

	bubble(t, "forgets old panics after ResetAfter", func(t *testing.T) {
		var r reports
		calls := 0
		err := run(tick.WithHook(t.Context(), r.hook()), tick.RestartPolicy{MaxPanics: 1, ResetAfter: time.Minute}, func(context.Context) error {
			if calls++; calls > 5 {
				return tick.ErrStop
			}
			time.Sleep(time.Minute)
			panic("p")
		})
		wantNil(t, err)
		if r.count() != 5 {
			t.Fatalf("%d reports", r.count())
		}
	})

	bubble(t, "an error fails the group", func(t *testing.T) {
		if err := run(t.Context(), tick.RestartPolicy{MaxPanics: 9}, func(context.Context) error { return errBoom }); err != errBoom {
			t.Fatalf("got %v", err)
		}
	})

	t.Run("logs a panic without a hook", func(t *testing.T) {
		l := captureLogs(t)
		synctest.Test(t, func(t *testing.T) {
			calls := 0
			wantNil(t, run(t.Context(), tick.RestartPolicy{MaxPanics: 1}, func(context.Context) error {
				if calls++; calls == 1 {
					panic("p")
				}
				return tick.ErrStop
			}))
		})
		if l.count() != 1 {
			t.Fatalf("logged %d times", l.count())
		}
	})

	// Loop panics in the function passed to Run, which returns that as an error.
	if _, ok := errors.AsType[*tick.PanicError](run(t.Context(), tick.RestartPolicy{MaxPanics: -1}, nil)); !ok {
		t.Fatal("a negative MaxPanics was accepted")
	}
}

func shutdown(t *testing.T, s interface{ Shutdown(context.Context) error }) {
	t.Helper()
	wantNil(t, s.Shutdown(context.Background()))
}

func TestPool(t *testing.T) {
	bubble(t, "runs typed tasks on its workers", func(t *testing.T) {
		p := tick.NewPool("p", 2, 10)
		defer shutdown(t, p)
		start := time.Now()
		n := p.Go(t.Context(), func(context.Context) (int, error) { time.Sleep(time.Second); return 1, nil })
		s := p.Go(t.Context(), func(context.Context) (string, error) { time.Sleep(time.Second); return "x", nil })
		m := p.Go(t.Context(), after(time.Second))
		nv, _ := n.Wait()
		sv, _ := s.Wait()
		if nv != 1 || sv != "x" {
			t.Fatalf("got %v %v", nv, sv)
		}
		wantElapsed(t, start, time.Second)
		_, _ = m.Wait()
		wantElapsed(t, start, 2*time.Second)
	})

	bubble(t, "full: TryGo refuses, Go waits or is canceled", func(t *testing.T) {
		p := tick.NewPool("p", 1, 1)
		defer shutdown(t, p)
		p.Go(t.Context(), after(10*time.Second))
		synctest.Wait()
		p.Go(t.Context(), after(0))

		task, err := p.TryGo(t.Context(), value(1))
		wantIs(t, err, tick.ErrPoolFull)
		wantIs(t, err, tick.ErrNotStarted)
		if task != nil {
			t.Fatal("got a task")
		}

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		_, err = p.Go(ctx, value(1)).Wait()
		wantIs(t, err, context.DeadlineExceeded)
		wantIs(t, err, tick.ErrNotStarted)
		wantElapsed(t, start, time.Second)

		v, err := p.Go(t.Context(), value(7)).Wait()
		if v != 7 || err != nil {
			t.Fatalf("got %d, %v", v, err)
		}
		wantElapsed(t, start, 10*time.Second)
	})

	bubble(t, "a task canceled in the queue never runs", func(t *testing.T) {
		p := tick.NewPool("p", 1, 1)
		defer shutdown(t, p)
		p.Go(t.Context(), after(time.Second))
		ctx, cancel := context.WithCancel(t.Context())
		task := p.Go(ctx, func(context.Context) (int, error) { t.Error("ran"); return 0, nil })
		cancel()
		_, err := task.Wait()
		wantIs(t, err, tick.ErrNotStarted)
		wantIs(t, err, context.Canceled)
	})

	bubble(t, "the caller cancels a running task, and its values arrive", func(t *testing.T) {
		type key struct{}
		p := tick.NewPool("p", 1, 1)
		defer shutdown(t, p)
		ctx, cancel := context.WithCancel(context.WithValue(t.Context(), key{}, "v"))
		read := func(ctx context.Context) (any, error) { return ctx.Value(key{}), nil }
		for _, c := range []context.Context{ctx, context.WithoutCancel(ctx)} {
			if v, err := p.Go(c, read).Wait(); v != "v" || err != nil {
				t.Fatalf("got %v, %v", v, err)
			}
		}
		task := p.Go(ctx, untilCanceled)
		synctest.Wait()
		cancel()
		_, err := task.Wait()
		wantIs(t, err, context.Canceled)
		wantNotIs(t, err, tick.ErrNotStarted)
	})

	bubble(t, "reports a panic of an ignored task, and goes on", func(t *testing.T) {
		var r reports
		p := tick.NewPool("p", 1, 5)
		defer shutdown(t, p)
		ctx := tick.WithHook(t.Context(), r.hook())
		p.Go(ctx, panicking("p"))
		_, err := p.Go(ctx, panicking("q")).Wait()
		wantPanicError(t, err, "p", "q")
		if r.count() != 2 {
			t.Fatalf("%d reports", r.count())
		}
	})

	bubble(t, "replaces a worker after Goexit", func(t *testing.T) {
		p := tick.NewPool("p", 1, 5)
		defer shutdown(t, p)
		_, err := p.Go(t.Context(), func(context.Context) (int, error) { runtime.Goexit(); return 0, nil }).Wait()
		wantIs(t, err, tick.ErrGoexit)
		_, err = p.Go(t.Context(), value(1)).Wait()
		wantNil(t, err)
	})

	wantPanic(t, func() { tick.NewPool("p", 0, 1) })
	wantPanic(t, func() { tick.NewPool("p", 1, -1) })
}

func TestPoolShutdown(t *testing.T) {
	bubble(t, "drains the queue and refuses new tasks", func(t *testing.T) {
		p := tick.NewPool("p", 1, 5)
		var ran atomic.Int64
		for range 5 {
			p.Go(t.Context(), func(context.Context) (none, error) { time.Sleep(time.Second); ran.Add(1); return none{}, nil })
		}
		shutdown(t, p)
		shutdown(t, p)
		if ran.Load() != 5 {
			t.Fatalf("ran %d", ran.Load())
		}
		_, err := p.Go(t.Context(), value(1)).Wait()
		wantIs(t, err, tick.ErrPoolClosed)
		_, err = p.TryGo(t.Context(), value(1))
		wantIs(t, err, tick.ErrPoolClosed)
	})

	bubble(t, "frees a caller that waits for room", func(t *testing.T) {
		p := tick.NewPool("p", 1, 0)
		synctest.Wait()
		p.Go(t.Context(), after(time.Minute))
		go func() {
			start := time.Now()
			_, err := p.Go(t.Context(), value(1)).Wait()
			wantIs(t, err, tick.ErrPoolClosed)
			wantElapsed(t, start, 0)
		}()
		synctest.Wait()
		shutdown(t, p)
	})

	bubble(t, "cancels what is left when its context ends", func(t *testing.T) {
		p := tick.NewPool("p", 2, 5)
		var causes [2]error
		for i, ctx := range []context.Context{t.Context(), context.Background()} { // with and without a Done channel
			p.Go(ctx, func(ctx context.Context) (none, error) {
				<-ctx.Done()
				causes[i] = context.Cause(ctx)
				time.Sleep(time.Second)
				return none{}, ctx.Err()
			})
		}
		synctest.Wait()
		queued := p.Go(t.Context(), func(context.Context) (int, error) { t.Error("ran"); return 0, nil })
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		start := time.Now()
		err := p.Shutdown(ctx)
		wantIs(t, err, context.DeadlineExceeded)
		wantElapsed(t, start, time.Minute+time.Second) // it waited for the tasks
		for _, c := range causes {
			wantIs(t, c, tick.ErrPoolClosed)
		}
		_, err = queued.Wait()
		wantIs(t, err, tick.ErrNotStarted)
		wantIs(t, err, tick.ErrPoolClosed)
	})

	bubble(t, "loses no task to a race with Go", func(t *testing.T) {
		for i := range 300 {
			p := tick.NewPool("p", 3, tick.Queue(i%4))
			var ran, accepted atomic.Int64
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					for range 5 {
						_, err := p.Go(t.Context(), func(context.Context) (none, error) { ran.Add(1); return none{}, nil }).Wait()
						if err == nil {
							accepted.Add(1)
						} else if !errors.Is(err, tick.ErrPoolClosed) {
							t.Errorf("got %v", err)
						}
					}
				})
			}
			runtime.Gosched()
			shutdown(t, p)
			wg.Wait()
			if ran.Load() != accepted.Load() {
				t.Fatalf("ran %d, accepted %d", ran.Load(), accepted.Load())
			}
		}
	})
}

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
	do := func(t *testing.T, b *tick.Batcher[int, int], items ...int) *sync.WaitGroup {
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

	bubble(t, "starts after MaxWait", func(t *testing.T) {
		var r recorder
		b := tick.NewBatcher("b", double(&r, 0), 100, tick.MaxWait(time.Second), 1)
		defer shutdown(t, b)
		for range 2 {
			start := time.Now()
			do(t, b, 1, 2, 3).Wait()
			wantElapsed(t, start, time.Second)
		}
		if len(r.batches) != 2 || !slices.Equal(r.batches[0], []int{1, 2, 3}) {
			t.Fatalf("got %v", r.batches)
		}
	})

	bubble(t, "starts at MaxSize", func(t *testing.T) {
		var r recorder
		b := tick.NewBatcher("b", double(&r, 0), 2, tick.MaxWait(time.Hour), 4)
		defer shutdown(t, b)
		start := time.Now()
		do(t, b, 1, 2, 3, 4).Wait()
		wantElapsed(t, start, 0)
		if len(r.batches) != 2 {
			t.Fatalf("got %v", r.batches)
		}
	})

	bubble(t, "keeps the limit, and a batch that waits for it still grows", func(t *testing.T) {
		var r recorder
		b := tick.NewBatcher("b", double(&r, time.Second), 10, 0, 1)
		defer shutdown(t, b)
		start := time.Now()
		first := do(t, b, 1)
		second := do(t, b, 2)
		third := do(t, b, 3, 4)
		first.Wait()
		second.Wait()
		third.Wait()
		wantElapsed(t, start, 2*time.Second)
		if len(r.batches) != 2 || !slices.Equal(r.batches[1], []int{2, 3, 4}) {
			t.Fatalf("got %v", r.batches)
		}
	})

	bubble(t, "leaves out an item that was canceled before the start", func(t *testing.T) {
		var r recorder
		b := tick.NewBatcher("b", double(&r, 0), 10, tick.MaxWait(time.Minute), 1)
		defer shutdown(t, b)
		ctx, cancel := context.WithCancel(t.Context())
		first := do(t, b, 1)
		go func() {
			_, err := b.Do(ctx, 2)
			wantIs(t, err, tick.ErrNotStarted)
			wantIs(t, err, context.Canceled)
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

	bubble(t, "does not run for nobody", func(t *testing.T) {
		b := tick.NewBatcher("b", func(context.Context, []int) ([]int, error) { t.Error("ran"); return nil, nil }, 10, tick.MaxWait(time.Minute), 1)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := b.Do(ctx, 1)
		wantIs(t, err, tick.ErrNotStarted)
		shutdown(t, b)
	})

	bubble(t, "a caller can leave a running batch", func(t *testing.T) {
		var r recorder
		b := tick.NewBatcher("b", double(&r, time.Minute), 1, 0, 1)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		_, err := b.Do(ctx, 1)
		wantIs(t, err, context.DeadlineExceeded)
		wantNotIs(t, err, tick.ErrNotStarted)
		wantElapsed(t, start, time.Second)
		shutdown(t, b)
		wantElapsed(t, start, time.Minute)
	})

	bubble(t, "gives every caller the failure", func(t *testing.T) {
		var r reports
		for _, tt := range []struct {
			name  string
			f     func(context.Context, []int) ([]int, error)
			check func(error)
		}{
			{"error", func(context.Context, []int) ([]int, error) { return nil, errBoom }, func(err error) { wantIs(t, err, errBoom) }},
			{"panic", func(context.Context, []int) ([]int, error) { panic("p") }, func(err error) { wantPanicError(t, err, "b", "p") }},
			{"goexit", func(context.Context, []int) ([]int, error) { runtime.Goexit(); return nil, nil }, func(err error) { wantIs(t, err, tick.ErrGoexit) }},
			{"short", func(context.Context, []int) ([]int, error) { return []int{1}, nil }, func(err error) {
				if err == nil {
					t.Error("a missing result was not noticed")
				}
			}},
		} {
			b := tick.NewBatcher("b", tt.f, 2, tick.MaxWait(time.Second), 1)
			ctx := tick.WithHook(t.Context(), r.hook())
			var wg sync.WaitGroup
			for range 4 { // two batches: the second shows that the goroutine goes on
				wg.Go(func() { _, err := b.Do(ctx, 1); tt.check(err) })
			}
			wg.Wait()
			shutdown(t, b)
		}
		if r.count() != 2 {
			t.Fatalf("%d panics reported, want one for each batch", r.count())
		}
	})

	for _, f := range []func(){
		func() { tick.NewBatcher("b", double(nil, 0), 0, 0, 1) },
		func() { tick.NewBatcher("b", double(nil, 0), 1, -1, 1) },
		func() { tick.NewBatcher("b", double(nil, 0), 1, 0, 0) },
	} {
		wantPanic(t, f)
	}
}

func TestBatcherShutdown(t *testing.T) {
	echo := func(_ context.Context, items []int) ([]int, error) { return items, nil }

	bubble(t, "runs the waiting items at once and refuses new ones", func(t *testing.T) {
		b := tick.NewBatcher("b", echo, 10, tick.MaxWait(time.Hour), 1)
		start := time.Now()
		go func() {
			if v, err := b.Do(t.Context(), 5); v != 5 || err != nil {
				t.Errorf("got %d, %v", v, err)
			}
		}()
		synctest.Wait()
		shutdown(t, b)
		shutdown(t, b)
		wantElapsed(t, start, 0)
		_, err := b.Do(t.Context(), 1)
		wantIs(t, err, tick.ErrBatcherClosed)
		wantIs(t, err, tick.ErrNotStarted)
	})

	bubble(t, "cancels what is left when its context ends", func(t *testing.T) {
		b := tick.NewBatcher("b", func(ctx context.Context, _ []int) ([]int, error) {
			<-ctx.Done()
			return nil, context.Cause(ctx)
		}, 1, 0, 1)
		errs := make([]error, 2)
		for i := range errs {
			go func() { _, errs[i] = b.Do(t.Context(), i) }()
			synctest.Wait()
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		wantIs(t, b.Shutdown(ctx), context.DeadlineExceeded)
		synctest.Wait()
		wantIs(t, errs[0], tick.ErrBatcherClosed)
		wantNotIs(t, errs[0], tick.ErrNotStarted)
		wantIs(t, errs[1], tick.ErrNotStarted)
	})

	bubble(t, "answers every caller in a race", func(t *testing.T) {
		for i := range 300 {
			b := tick.NewBatcher("b", echo, tick.MaxSize(1+i%5), tick.MaxWait(i%3), tick.Limit(1+i%2))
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
					if err != nil && !errors.Is(err, tick.ErrBatcherClosed) && !errors.Is(err, context.Canceled) {
						t.Errorf("got %v", err)
					}
				})
			}
			runtime.Gosched()
			shutdown(t, b)
			wg.Wait()
		}
	})
}

func TestBatcherResultThatIsReady(t *testing.T) {
	bubble(t, "wins over the end of the context", func(t *testing.T) {
		b := tick.NewBatcher("b", func(_ context.Context, in []int) ([]int, error) { return slices.Clone(in), nil }, 1, 0, 1)
		for i := range 60 {
			got, err := b.Do(newLate(t.Context()), i)
			wantNil(t, err)
			if got != i {
				t.Fatalf("got %d, want %d", got, i)
			}
		}
		wantNil(t, b.Shutdown(t.Context()))
	})
}

func TestBatcherTooManyResults(t *testing.T) {
	bubble(t, "is an error", func(t *testing.T) {
		b := tick.NewBatcher("b", func(_ context.Context, in []int) ([]int, error) { return append(slices.Clone(in), 0), nil }, 1, 0, 1)
		_, err := b.Do(t.Context(), 1)
		if err == nil {
			t.Fatal("a batch that returns more results than items is not an error")
		}
		wantNil(t, b.Shutdown(t.Context()))
	})
}
