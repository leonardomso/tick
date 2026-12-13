package pool_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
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

func exit(context.Context) (int, error) { runtime.Goexit(); return 0, nil }

type ending struct {
	name   string
	f      func(context.Context) (int, error)
	failed bool
	check  func(t *testing.T, err error)
}

// endings are the ways in which a function can end.
func endings() []ending {
	return []ending{
		{"value", check.Value(1), false, check.Nil},
		{"error", check.Failure(check.ErrBoom), true, func(t *testing.T, err error) { check.Is(t, err, check.ErrBoom) }},
		{"panic", check.Panicking("p"), true, func(t *testing.T, err error) { check.PanicError(t, err, "p", "p") }},
		{"panic with an error", check.Panicking(context.Canceled), true, func(t *testing.T, err error) {
			check.PanicError(t, err, "p", context.Canceled)
			check.NotIs(t, err, context.Canceled)
		}},
		{"nil function", nil, true, func(t *testing.T, err error) {
			if _, ok := errors.AsType[*tick.PanicError](err); !ok {
				t.Fatalf("got %v, want a PanicError", err)
			}
		}},
		{"Goexit", exit, true, func(t *testing.T, err error) { check.Is(t, err, tick.ErrGoexit) }},
	}
}

// TestPoolEndings ends a task in each way, before and after each Shutdown.
func TestPoolEndings(t *testing.T) {
	for _, end := range endings() {
		for _, cancelable := range []bool{false, true} {
			for _, moment := range []string{"no Shutdown", "Shutdown waits", "Shutdown canceled"} {
				check.Bubble(t, fmt.Sprintf("%s, %s, cancelable %v", end.name, moment, cancelable), func(t *testing.T) {
					var r check.Reports
					ctx := tick.WithHook(context.Background(), r.Hook())
					if cancelable {
						var cancel context.CancelFunc
						ctx, cancel = context.WithCancel(ctx)
						defer cancel()
					}
					p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
					task := p.Go(ctx, func(ctx context.Context) (int, error) { time.Sleep(time.Minute); return end.f(ctx) })
					synctest.Wait()
					stop, cancel := context.WithCancel(context.Background())
					defer cancel()
					result := make(chan error, 1)
					if moment != "no Shutdown" {
						go func() { result <- p.Shutdown(stop) }()
						synctest.Wait()
					}
					if moment == "Shutdown canceled" {
						cancel()
					}
					_, err := task.Wait()
					end.check(t, err)
					check.NotIs(t, err, tick.ErrNotStarted)
					if moment == "no Shutdown" {
						// The only worker still works.
						_, err = p.Go(ctx, check.Value(1)).Wait()
						check.Nil(t, err)
						result <- p.Shutdown(stop)
					}
					if err := <-result; (err != nil) != (end.failed && moment == "Shutdown canceled") {
						t.Fatalf("Shutdown returned %v", err)
					}
					if s := p.Stats(); s.Failed != map[bool]int64{true: 1}[end.failed] || s.Running+s.Queued != 0 {
						t.Fatalf("got %+v", s)
					}
				})
			}
		}
	}
}

func TestPoolHostileHooks(t *testing.T) {
	// Each field of the hook ends in each way. The pool must go on.
	for _, field := range []string{"TaskStart", "TaskEnd", "Panicked"} {
		for _, how := range []string{"panic", "Goexit"} {
			t.Run(field+" "+how, func(t *testing.T) {
				check.CaptureLogs(t)
				synctest.Test(t, func(t *testing.T) {
					do := func() {
						if how == "panic" {
							panic("hook")
						}
						runtime.Goexit()
					}
					hook := &tick.Hook{}
					switch field {
					case "TaskStart":
						hook.TaskStart = func(context.Context, tick.TaskInfo) context.Context { do(); return nil }
					case "TaskEnd":
						hook.TaskEnd = func(context.Context, tick.TaskInfo, error) { do() }
					case "Panicked":
						hook.Panicked = func(context.Context, *tick.PanicError) { do() }
					}
					p := pool.New("p", pool.Policy{Workers: 2, Queue: 2})
					ctx := tick.WithHook(t.Context(), hook)
					for range 10 {
						_, err := p.Go(ctx, check.Panicking("task")).Wait()
						if err == nil {
							t.Fatal("the failure is lost")
						}
					}
					// Both workers still work, at the same time.
					start := time.Now()
					a, b := p.Go(t.Context(), check.After(time.Second)), p.Go(t.Context(), check.After(time.Second))
					_, errA := a.Wait()
					_, errB := b.Wait()
					check.Nil(t, errors.Join(errA, errB))
					check.Elapsed(t, start, time.Second)
					check.Shutdown(t, p)
					statsWant(t, p, pool.Stats{Completed: 2, Failed: 10})
				})
			})
		}
	}
	check.Bubble(t, "a TaskStart that returns no context", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 0})
		defer check.Shutdown(t, p)
		hook := &tick.Hook{TaskStart: func(context.Context, tick.TaskInfo) context.Context { return nil }}
		_, err := p.Go(tick.WithHook(t.Context(), hook), func(ctx context.Context) (int, error) { return 1, ctx.Err() }).Wait()
		check.Nil(t, err)
	})
}

func TestPoolCallsItself(t *testing.T) {
	check.Bubble(t, "Go on a full pool waits until Shutdown, and then both end", func(t *testing.T) {
		for queue := range 3 {
			p := pool.New("p", pool.Policy{Workers: 1, Queue: queue})
			var inner error
			outer := p.Go(t.Context(), func(ctx context.Context) (int, error) {
				for range queue {
					p.Go(ctx, check.Value(1))
				}
				_, inner = p.Go(ctx, check.Value(1)).Wait()
				return 1, nil
			})
			synctest.Wait()
			statsWant(t, p, pool.Stats{Running: 1, Queued: queue})
			check.Shutdown(t, p)
			check.Is(t, inner, pool.ErrClosed)
			check.Is(t, inner, tick.ErrNotStarted)
			_, err := outer.Wait()
			check.Nil(t, err)
		}
	})
	check.Bubble(t, "a task that waits for its own queue ends with its context", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := p.Go(ctx, func(ctx context.Context) (int, error) { return p.Go(ctx, check.Value(1)).WaitContext(ctx) }).Wait()
		check.Is(t, err, context.DeadlineExceeded)
		check.Shutdown(t, p)
	})
	check.Bubble(t, "TryGo never waits", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 0})
		defer check.Shutdown(t, p)
		_, err := p.Go(t.Context(), func(ctx context.Context) (int, error) { _, err := p.TryGo(ctx, check.Value(1)); return 0, err }).Wait()
		check.Is(t, err, pool.ErrFull)
	})
}

// odd is a context that keeps its state in its own fields.
type odd struct {
	context.Context

	done chan struct{}
	err  atomic.Value
}

func (c *odd) Done() <-chan struct{} { return c.done }

func (c *odd) Err() error {
	err, _ := c.err.Load().(error)
	return err
}

func (c *odd) end(err error) { c.err.Store(err); close(c.done) }

func TestPoolOddContexts(t *testing.T) {
	newOdd := func() *odd { return &odd{Context: context.Background(), done: make(chan struct{})} }
	check.Bubble(t, "a type of the user ends a task at each moment", func(t *testing.T) {
		for _, moment := range []string{"before", "waits", "queued", "running"} {
			p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
			release := make(chan struct{})
			block := func(context.Context) (int, error) { <-release; return 0, nil }
			if moment != "running" {
				p.Go(t.Context(), block)
				synctest.Wait()
			}
			if moment == "waits" {
				p.Go(t.Context(), check.Value(1)) // fills the queue
			}
			ctx := newOdd()
			if moment == "before" {
				ctx.end(check.ErrBoom)
			}
			result := make(chan error, 1)
			go func() { _, err := p.Go(ctx, check.UntilCanceled).Wait(); result <- err }()
			synctest.Wait()
			if moment != "before" {
				ctx.end(check.ErrBoom)
			}
			synctest.Wait()
			close(release)
			err := <-result
			check.Is(t, err, check.ErrBoom)
			if errors.Is(err, tick.ErrNotStarted) == (moment == "running") {
				t.Fatalf("%s: got %v", moment, err)
			}
			check.Shutdown(t, p)
		}
	})
	check.Bubble(t, "a cause arrives in the task and in its error", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		defer check.Shutdown(t, p)
		ctx, cancel := context.WithCancelCause(t.Context())
		task := p.Go(ctx, func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, context.Cause(ctx) })
		synctest.Wait()
		queued := p.Go(ctx, check.Value(1))
		cancel(check.ErrBoom)
		_, err := task.Wait()
		check.Is(t, err, check.ErrBoom)
		_, err = queued.Wait()
		check.Is(t, err, check.ErrBoom)
		check.Is(t, err, context.Canceled)
		check.Is(t, err, tick.ErrNotStarted)
	})
	check.Bubble(t, "a deadline arrives, also one that has passed", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		defer check.Shutdown(t, p)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := p.Go(ctx, func(ctx context.Context) (int, error) {
			if _, ok := ctx.Deadline(); !ok {
				t.Error("the deadline is lost")
			}
			return 0, nil
		}).Wait()
		check.Nil(t, err)
		<-ctx.Done()
		_, err = p.TryGo(ctx, check.Value(1))
		check.Is(t, err, context.DeadlineExceeded)
	})
	check.Bubble(t, "a nil context panics in the caller, and the pool goes on", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		defer check.Shutdown(t, p)
		check.Panics(t, func() { p.Go(nil, check.Value(1)) }) //nolint:staticcheck // this is the test
		_, err := p.Go(t.Context(), check.Value(1)).Wait()
		check.Nil(t, err)
	})
	check.Bubble(t, "a task sees the cancel of the pool in a context below its own", func(t *testing.T) {
		for _, parent := range []context.Context{context.Background(), t.Context(), newOdd()} {
			p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
			task := p.Go(parent, func(ctx context.Context) (int, error) {
				child, cancel := context.WithTimeout(ctx, time.Hour)
				defer cancel()
				<-child.Done()
				return 0, context.Cause(child)
			})
			synctest.Wait()
			ended, cancel := context.WithCancel(context.Background())
			cancel()
			check.Is(t, p.Shutdown(ended), context.Canceled)
			_, err := task.Wait()
			check.Is(t, err, pool.ErrClosed)
		}
	})
}

func TestPoolExtremeSettings(t *testing.T) {
	check.Bubble(t, "many workers and a large queue", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 2000, Queue: 1 << 16})
		start := time.Now()
		for range 4000 {
			p.Go(t.Context(), check.After(time.Second))
		}
		check.Shutdown(t, p)
		check.Elapsed(t, start, 2*time.Second)
		statsWant(t, p, pool.Stats{Completed: 4000})
	})
	check.Bubble(t, "the largest queue needs no memory", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: math.MaxInt})
		for range 1000 {
			_, err := p.TryGo(t.Context(), check.Value(1))
			check.Nil(t, err)
		}
		check.Shutdown(t, p)
		statsWant(t, p, pool.Stats{Completed: 1000})
	})
	// Such a setting cannot work, so it must panic at the call.
	check.Panics(t, func() { pool.New("p", pool.Policy{Workers: math.MaxInt, Queue: 1}) })
	check.Panics(t, func() { pool.New("p", pool.Policy{Workers: math.MinInt, Queue: 1}) })
	check.Panics(t, func() { pool.New("p", pool.Policy{Workers: 1, Queue: math.MinInt}) })
}

// TestPoolManyShutdowns calls Shutdown often at the same time. All calls must agree.
func TestPoolManyShutdowns(t *testing.T) {
	for _, cut := range []bool{false, true} {
		check.Bubble(t, fmt.Sprintf("cut %v", cut), func(t *testing.T) {
			p := pool.New("p", pool.Policy{Workers: 3, Queue: 3})
			for range 5 {
				p.Go(t.Context(), func(ctx context.Context) (int, error) {
					select {
					case <-ctx.Done():
						return 0, ctx.Err()
					case <-time.After(time.Minute):
						return 1, nil
					}
				})
			}
			var wg sync.WaitGroup
			var failed atomic.Int64
			for i := range 20 {
				wg.Go(func() {
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					if cut && i%3 == 0 {
						time.AfterFunc(time.Duration(i)*time.Second, cancel)
					}
					if p.Shutdown(ctx) != nil {
						failed.Add(1)
					}
					if s := p.Stats(); s.Running+s.Queued != 0 {
						t.Errorf("Shutdown returned with %+v", s)
					}
				})
			}
			wg.Wait()
			if want := map[bool]int64{true: 20}[cut]; failed.Load() != want {
				t.Fatalf("%d calls returned an error, want %d", failed.Load(), want)
			}
		})
	}
}

// TestPoolStress runs everything at the same time, and then counts.
func TestPoolStress(t *testing.T) {
	check.CaptureLogs(t)
	ends := endings()
	for range 60 {
		workers, queue := 1+rand.IntN(4), rand.IntN(4)
		p := pool.New("p", pool.Policy{Workers: workers, Queue: queue})
		var running, ran, good atomic.Int64
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				for range 25 {
					end := ends[rand.IntN(len(ends))]
					f := func(ctx context.Context) (int, error) {
						if n := running.Add(1); n > int64(workers) {
							t.Errorf("%d tasks run on %d workers", n, workers)
						}
						ran.Add(1)
						defer running.Add(-1)
						if rand.IntN(3) == 0 {
							runtime.Gosched()
						}
						return end.f(ctx)
					}
					ctx, cancel := context.WithCancel(context.Background())
					if rand.IntN(4) == 0 {
						go cancel()
					}
					var err error
					if rand.IntN(2) == 0 {
						_, err = p.Go(ctx, f).Wait()
					} else if task, refused := p.TryGo(ctx, f); refused != nil {
						err = refused
					} else {
						_, err = task.Wait()
					}
					cancel()
					if !errors.Is(err, tick.ErrNotStarted) {
						end.check(t, err)
						good.Add(1)
					}
				}
			})
		}
		for range 2 {
			wg.Go(func() {
				time.Sleep(time.Duration(rand.IntN(300)) * time.Microsecond)
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(rand.IntN(50))*time.Microsecond)
				defer cancel()
				_ = p.Shutdown(ctx)
				if n := running.Load(); n != 0 {
					t.Errorf("Shutdown returned while %d tasks ran", n)
				}
			})
		}
		wg.Wait()
		s := p.Stats()
		if s.Completed+s.Failed != ran.Load() || ran.Load() != good.Load() || s.Running+s.Queued != 0 {
			t.Fatalf("%d tasks ran, %d of them were answered, and the counts are %+v", ran.Load(), good.Load(), s)
		}
	}
}

// hookedCtx calls onDone each time when somebody asks for its Done channel.
type hookedCtx struct {
	context.Context

	onDone func()
}

func (c *hookedCtx) Done() <-chan struct{} { c.onDone(); return c.Context.Done() }

func TestPoolShutdownBetweenLookAndStart(t *testing.T) {
	check.Bubble(t, "still cancels the task", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		synctest.Wait()
		stop, cancel := context.WithCancel(context.Background())
		result := make(chan error, 1)
		release := make(chan struct{})
		p.Go(t.Context(), func(context.Context) (int, error) { <-release; return 0, nil })
		synctest.Wait()
		armed := false
		ctx := &hookedCtx{t.Context(), func() {
			if !armed {
				return
			}
			armed = false
			// The worker has seen that the pool is open, and the task has not
			// started. Shutdown now finds no task to cancel.
			cancel()
			go func() { result <- p.Shutdown(stop) }()
			time.Sleep(time.Second)
		}}
		task := p.Go(ctx, func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, context.Cause(ctx) })
		armed = true // from now on only the worker asks for Done
		close(release)
		_, err := task.Wait()
		check.Is(t, err, pool.ErrClosed)
		check.NotIs(t, err, tick.ErrNotStarted)
		check.Is(t, <-result, context.Canceled)
	})
}

func TestPoolReleasesWhatATaskUsed(t *testing.T) {
	t.Run("the context of a task ends with it", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		defer check.Shutdown(t, p)
		own, err := p.Go(t.Context(), func(ctx context.Context) (context.Context, error) { return ctx, ctx.Err() }).Wait()
		check.Nil(t, err)
		check.Is(t, own.Err(), context.Canceled)
	})
	t.Run("a task that is kept does not keep its function and its context", func(t *testing.T) {
		type key struct{}
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		defer check.Shutdown(t, p)
		var freed atomic.Int64
		big := func() *[1 << 16]byte {
			b := new([1 << 16]byte)
			runtime.AddCleanup(b, func(int) { freed.Add(1) }, 0)
			return b
		}
		start := func() *tick.Task[int] {
			b := big()
			ctx := context.WithValue(context.Background(), key{}, big())
			return p.Go(ctx, func(context.Context) (int, error) { return int(b[0]), nil })
		}
		task := start()
		_, err := task.Wait()
		check.Nil(t, err)
		_, _ = p.Go(context.Background(), check.Value(1)).Wait() // the worker has let go of the first one
		for range 100 {
			runtime.GC()
			time.Sleep(time.Millisecond)
			if freed.Load() == 2 {
				break
			}
		}
		if freed.Load() != 2 {
			t.Fatalf("%d of 2 are free", freed.Load())
		}
		runtime.KeepAlive(task)
	})
}
