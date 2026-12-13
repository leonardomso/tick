package pool_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/pool"
)

func TestPool(t *testing.T) {
	check.Bubble(t, "runs typed tasks on its workers", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 2, Queue: 10})
		defer check.Shutdown(t, p)
		start := time.Now()
		n := p.Go(t.Context(), func(context.Context) (int, error) { time.Sleep(time.Second); return 1, nil })
		s := p.Go(t.Context(), func(context.Context) (string, error) { time.Sleep(time.Second); return "x", nil })
		m := p.Go(t.Context(), check.After(time.Second))
		nv, _ := n.Wait()
		sv, _ := s.Wait()
		if nv != 1 || sv != "x" {
			t.Fatalf("got %v %v", nv, sv)
		}
		check.Elapsed(t, start, time.Second)
		_, _ = m.Wait()
		check.Elapsed(t, start, 2*time.Second)
	})

	check.Bubble(t, "full: TryGo refuses, Go waits or is canceled", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		defer check.Shutdown(t, p)
		p.Go(t.Context(), check.After(10*time.Second))
		synctest.Wait()
		p.Go(t.Context(), check.After(0))

		task, err := p.TryGo(t.Context(), check.Value(1))
		check.Is(t, err, pool.ErrFull)
		check.Is(t, err, tick.ErrNotStarted)
		if task != nil {
			t.Fatal("got a task")
		}

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		_, err = p.Go(ctx, check.Value(1)).Wait()
		check.Is(t, err, context.DeadlineExceeded)
		check.Is(t, err, tick.ErrNotStarted)
		check.Elapsed(t, start, time.Second)

		v, err := p.Go(t.Context(), check.Value(7)).Wait()
		if v != 7 || err != nil {
			t.Fatalf("got %d, %v", v, err)
		}
		check.Elapsed(t, start, 10*time.Second)
	})

	check.Bubble(t, "a task canceled in the queue never runs", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		defer check.Shutdown(t, p)
		p.Go(t.Context(), check.After(time.Second))
		ctx, cancel := context.WithCancel(t.Context())
		task := p.Go(ctx, func(context.Context) (int, error) { t.Error("ran"); return 0, nil })
		cancel()
		_, err := task.Wait()
		check.Is(t, err, tick.ErrNotStarted)
		check.Is(t, err, context.Canceled)
	})

	check.Bubble(t, "the caller cancels a running task, and its values arrive", func(t *testing.T) {
		type key struct{}
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		defer check.Shutdown(t, p)
		ctx, cancel := context.WithCancel(context.WithValue(t.Context(), key{}, "v"))
		read := func(ctx context.Context) (any, error) { return ctx.Value(key{}), nil }
		for _, c := range []context.Context{ctx, context.WithoutCancel(ctx)} {
			if v, err := p.Go(c, read).Wait(); v != "v" || err != nil {
				t.Fatalf("got %v, %v", v, err)
			}
		}
		task := p.Go(ctx, check.UntilCanceled)
		synctest.Wait()
		cancel()
		_, err := task.Wait()
		check.Is(t, err, context.Canceled)
		check.NotIs(t, err, tick.ErrNotStarted)
	})

	check.Bubble(t, "reports a panic of an ignored task, and goes on", func(t *testing.T) {
		var r check.Reports
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 5})
		defer check.Shutdown(t, p)
		ctx := tick.WithHook(t.Context(), r.Hook())
		p.Go(ctx, check.Panicking("p"))
		_, err := p.Go(ctx, check.Panicking("q")).Wait()
		check.PanicError(t, err, "p", "q")
		if r.Count() != 2 {
			t.Fatalf("%d reports", r.Count())
		}
	})

	check.Bubble(t, "replaces a worker after Goexit", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 5})
		defer check.Shutdown(t, p)
		_, err := p.Go(t.Context(), func(context.Context) (int, error) { runtime.Goexit(); return 0, nil }).Wait()
		check.Is(t, err, tick.ErrGoexit)
		_, err = p.Go(t.Context(), check.Value(1)).Wait()
		check.Nil(t, err)
	})

	check.Panics(t, func() { pool.New("p", pool.Policy{Workers: 0, Queue: 1}) })
	check.Panics(t, func() { pool.New("p", pool.Policy{Workers: 1, Queue: -1}) })
}

func TestPoolShutdown(t *testing.T) {
	check.Bubble(t, "drains the queue and refuses new tasks", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 5})
		var ran atomic.Int64
		for range 5 {
			p.Go(t.Context(), func(context.Context) (check.None, error) {
				time.Sleep(time.Second)
				ran.Add(1)
				return check.None{}, nil
			})
		}
		check.Shutdown(t, p)
		check.Shutdown(t, p)
		if ran.Load() != 5 {
			t.Fatalf("ran %d", ran.Load())
		}
		_, err := p.Go(t.Context(), check.Value(1)).Wait()
		check.Is(t, err, pool.ErrClosed)
		_, err = p.TryGo(t.Context(), check.Value(1))
		check.Is(t, err, pool.ErrClosed)
	})

	check.Bubble(t, "frees a caller that waits for room", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 0})
		synctest.Wait()
		p.Go(t.Context(), check.After(time.Minute))
		go func() {
			start := time.Now()
			_, err := p.Go(t.Context(), check.Value(1)).Wait()
			check.Is(t, err, pool.ErrClosed)
			check.Elapsed(t, start, 0)
		}()
		synctest.Wait()
		check.Shutdown(t, p)
	})

	check.Bubble(t, "cancels what is left when its context ends", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 2, Queue: 5})
		var causes [2]error
		for i, ctx := range []context.Context{t.Context(), context.Background()} { // with and without a Done channel
			p.Go(ctx, func(ctx context.Context) (check.None, error) {
				<-ctx.Done()
				causes[i] = context.Cause(ctx)
				time.Sleep(time.Second)
				return check.None{}, ctx.Err()
			})
		}
		synctest.Wait()
		queued := p.Go(t.Context(), func(context.Context) (int, error) { t.Error("ran"); return 0, nil })
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		start := time.Now()
		err := p.Shutdown(ctx)
		check.Is(t, err, context.DeadlineExceeded)
		check.Elapsed(t, start, time.Minute+time.Second) // it waited for the tasks
		for _, c := range causes {
			check.Is(t, c, pool.ErrClosed)
		}
		_, err = queued.Wait()
		check.Is(t, err, tick.ErrNotStarted)
		check.Is(t, err, pool.ErrClosed)
	})

	check.Bubble(t, "loses no task to a race with Go", func(t *testing.T) {
		for i := range 300 {
			p := pool.New("p", pool.Policy{Workers: 3, Queue: i % 4})
			var ran, accepted atomic.Int64
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					for range 5 {
						_, err := p.Go(t.Context(), func(context.Context) (check.None, error) { ran.Add(1); return check.None{}, nil }).Wait()
						if err == nil {
							accepted.Add(1)
						} else if !errors.Is(err, pool.ErrClosed) {
							t.Errorf("got %v", err)
						}
					}
				})
			}
			runtime.Gosched()
			check.Shutdown(t, p)
			wg.Wait()
			if ran.Load() != accepted.Load() {
				t.Fatalf("ran %d, accepted %d", ran.Load(), accepted.Load())
			}
		}
	})
}

func TestPoolShutdownCutsOneTask(t *testing.T) {
	for _, tt := range []struct {
		name string
		f    func(context.Context) (int, error)
		cut  bool
	}{
		{"that finishes after the cancel is not cut", check.Value(1), false},
		{"that returns the cause is cut", func(ctx context.Context) (int, error) { return 0, context.Cause(ctx) }, true},
		{"that fails after the cancel is cut", check.Failure(check.ErrBoom), true},
		{"that calls Goexit is cut", func(context.Context) (int, error) { runtime.Goexit(); return 0, nil }, true},
	} {
		check.Bubble(t, tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			time.AfterFunc(time.Second, cancel)
			for _, parent := range []context.Context{t.Context(), context.Background()} { // with and without a Done channel
				p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
				p.Go(parent, func(ctx context.Context) (int, error) { <-ctx.Done(); return tt.f(ctx) })
				synctest.Wait()
				err := p.Shutdown(ctx)
				again := p.Shutdown(t.Context()) // each call gives the same answer
				if !tt.cut {
					check.Nil(t, err)
					check.Nil(t, again)
					continue
				}
				check.Is(t, err, context.Canceled)
				if again == nil {
					t.Fatal("the second Shutdown does not report the cut")
				}
			}
		})
	}
}

// detached is a context of a user that keeps the values of a request, but not
// its end. Some programs wrote this before context.WithoutCancel existed.
type detached struct{ context.Context }

func (detached) Done() <-chan struct{}       { return nil }
func (detached) Err() error                  { return nil }
func (detached) Deadline() (time.Time, bool) { return time.Time{}, false }

func TestPoolCauseOfDetachedContext(t *testing.T) {
	type key struct{}
	check.Bubble(t, "is the one of the pool, and not of the request", func(t *testing.T) {
		request, end := context.WithCancelCause(context.WithValue(t.Context(), key{}, "v"))
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		task := p.Go(detached{request}, func(ctx context.Context) (any, error) {
			if err := context.Cause(ctx); err != nil {
				t.Errorf("the cause before the end is %v", err)
			}
			<-ctx.Done()
			child, cancel := context.WithCancel(ctx)
			defer cancel()
			check.Is(t, context.Cause(child), pool.ErrClosed)
			return ctx.Value(key{}), context.Cause(ctx)
		})
		synctest.Wait()
		end(check.ErrBoom) // the request has ended, and the task goes on
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		check.Is(t, p.Shutdown(ctx), context.DeadlineExceeded)
		v, err := task.Wait()
		check.Is(t, err, pool.ErrClosed)
		check.NotIs(t, err, check.ErrBoom)
		if v != "v" {
			t.Fatalf("got the value %v", v)
		}
	})
}

func TestPanicInPanicked(t *testing.T) {
	l := check.CaptureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		defer check.Shutdown(t, p)
		ctx := tick.WithHook(t.Context(), &tick.Hook{Panicked: func(context.Context, *tick.PanicError) { panic("hook") }})
		task, err := p.TryGo(ctx, check.Panicking("task"))
		check.Nil(t, err)
		_, err = task.Wait()
		check.PanicError(t, err, "p", "task")
	})
	if l.Count() != 2 {
		t.Fatalf("logged %d panics, want the one of the task and the one of the hook", l.Count())
	}
}

func ExamplePool() {
	ctx := context.Background()
	sendCallback := func(context.Context) (string, error) {
		return "sent", nil
	}

	// When the program starts:
	workers := pool.New("callbacks", pool.Policy{
		Workers: 8,
		Queue:   1000,
	})

	// In a request:
	task := workers.Go(ctx, sendCallback)
	answer, err := task.Wait() // only if you need the result
	fmt.Println(answer, err)

	// When the program stops:
	stopCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	err = workers.Shutdown(stopCtx)

	fmt.Println(err)
	// Output:
	// sent <nil>
	// <nil>
}

func ExamplePool_Stats() {
	ctx := context.Background()
	workers := pool.New("callbacks", pool.Policy{
		Workers: 8,
		Queue:   1000,
	})
	sendCallback := func(context.Context) (string, error) {
		return "sent", nil
	}
	_, err := workers.Go(ctx, sendCallback).Wait()

	stats := workers.Stats()
	fmt.Println("waiting:", stats.Queued)
	fmt.Println("failed:", stats.Failed)

	fmt.Println(err, workers.Shutdown(ctx))
	// Output:
	// waiting: 0
	// failed: 0
	// <nil> <nil>
}

func ExamplePool_TryGo() {
	ctx := context.Background()
	workers := pool.New("callbacks", pool.Policy{
		Workers: 1,
		Queue:   0,
	})
	started, release := make(chan struct{}), make(chan struct{})
	workers.Go(ctx, func(context.Context) (string, error) {
		close(started)
		<-release
		return "sent", nil
	})
	<-started // the only worker is now busy, and the pool has no queue
	sendCallback := func(context.Context) (string, error) {
		return "sent", nil
	}

	_, err := workers.TryGo(ctx, sendCallback)
	if errors.Is(err, pool.ErrFull) {
		fmt.Println("busy, try again later")
	}

	close(release)
	fmt.Println(workers.Shutdown(ctx))
	// Output:
	// busy, try again later
	// <nil>
}

// A payment must never be canceled, also if the program has no more time.
func ExamplePool_Drain() {
	ctx := context.Background()
	payments := pool.New("payments", pool.Policy{
		Workers: 8,
		Queue:   1000,
	})
	answered := make(chan struct{})
	payments.Go(ctx, func(context.Context) (string, error) {
		<-answered
		return "paid", nil
	})

	stopCtx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	err := payments.Drain(stopCtx)
	if errors.Is(err, context.DeadlineExceeded) {
		fmt.Println("some payments still run")
	}

	close(answered) // the payment was not canceled, so it can still end
	fmt.Println(payments.Drain(ctx), payments.Stats().Completed)
	// Output:
	// some payments still run
	// <nil> 1
}
