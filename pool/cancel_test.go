package pool_test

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
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/pool"
)

// occupy gives each worker of p a task that ends when release is called.
func occupy(p *pool.Pool, workers int) (release func()) {
	end := make(chan struct{})
	for range workers {
		p.Go(context.Background(), func(context.Context) (int, error) { <-end; return 0, nil })
	}
	synctest.Wait()
	return func() { close(end) }
}

// wantStats fails the test unless p has these counts.
func wantStats(t *testing.T, p *pool.Pool, want pool.Stats) {
	t.Helper()
	if got := p.Stats(); got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

// A task whose context ends in the queue gets its result at once, and not when a worker is
// free.
func TestCanceledTaskLeavesTheQueue(t *testing.T) {
	type start = func(ctx context.Context, p *pool.Pool, f func(context.Context) (int, error)) *tick.Task[int]
	for name, start := range map[string]start{
		"Go": func(ctx context.Context, p *pool.Pool, f func(context.Context) (int, error)) *tick.Task[int] {
			return p.Go(ctx, f)
		},
		"TryGo": func(ctx context.Context, p *pool.Pool, f func(context.Context) (int, error)) *tick.Task[int] {
			task, err := p.TryGo(ctx, f)
			if err != nil {
				panic(err)
			}
			return task
		},
		"GoKey with a free key": func(ctx context.Context, p *pool.Pool, f func(context.Context) (int, error)) *tick.Task[int] {
			return p.GoKey(ctx, "free", f)
		},
		"GoKey behind a task that waits": func(ctx context.Context, p *pool.Pool, f func(context.Context) (int, error)) *tick.Task[int] {
			p.GoKey(context.Background(), "busy", check.Value(1))
			return p.GoKey(ctx, "busy", f)
		},
	} {
		check.Bubble(t, name, func(t *testing.T) {
			p := pool.New("p", pool.Policy{Workers: 2, Queue: 2})
			release := occupy(p, 2)
			reason := errors.New("client left")
			ctx, cancel := context.WithCancelCause(t.Context())
			var ran atomic.Bool
			task := start(ctx, p, func(context.Context) (int, error) { ran.Store(true); return 1, nil })
			queued := p.Stats().Queued
			time.AfterFunc(time.Second, func() { cancel(reason) })
			begin := time.Now()
			_, err := task.Wait() // while both workers are busy
			check.Elapsed(t, begin, time.Second)
			for _, want := range []error{tick.ErrNotStarted, context.Canceled, reason} {
				check.Is(t, err, want)
			}
			if got := p.Stats(); got.Queued != queued-1 || got.Dropped != 1 {
				t.Fatalf("got %+v after %d were in the queue", got, queued)
			}
			release()
			check.Shutdown(t, p)
			if ran.Load() {
				t.Fatal("the function ran")
			}
		})
	}
}

func TestCanceledTasksMakeRoom(t *testing.T) {
	check.Bubble(t, "for TryGo", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 4})
		release := occupy(p, 1)
		ctx, cancel := context.WithCancel(t.Context())
		for range 4 {
			p.Go(ctx, check.Value(0))
		}
		_, err := p.TryGo(t.Context(), check.Value(1))
		check.Is(t, err, pool.ErrFull)
		cancel()
		synctest.Wait()
		for range 4 {
			_, err = p.TryGo(t.Context(), check.Value(1))
			check.Nil(t, err)
		}
		_, err = p.TryGo(t.Context(), check.Value(1))
		check.Is(t, err, pool.ErrFull)
		release()
		check.Shutdown(t, p)
		wantStats(t, p, pool.Stats{Accepted: 9, Completed: 5, Dropped: 4, Refused: 2})
	})

	check.Bubble(t, "for callers that wait, in order", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 2})
		release := occupy(p, 1)
		ctx, cancel := context.WithCancel(t.Context())
		for range 2 {
			p.Go(ctx, check.Value(0))
		}
		var order []int
		var accepted atomic.Int64
		for i := range 3 {
			go func() {
				p.Go(context.Background(), func(context.Context) (int, error) { order = append(order, i); return i, nil })
				accepted.Add(1)
			}()
			synctest.Wait()
		}
		if accepted.Load() != 0 {
			t.Fatal("a full queue accepted a task")
		}
		cancel()
		synctest.Wait()
		if accepted.Load() != 2 {
			t.Fatalf("%d callers got a place, want 2", accepted.Load())
		}
		release()
		synctest.Wait()
		check.Shutdown(t, p)
		if !slices.Equal(order, []int{0, 1, 2}) {
			t.Fatalf("ran in the order %v", order)
		}
	})

	check.Bubble(t, "for a caller of the same key", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 2, Queue: 1})
		end := make(chan struct{})
		p.GoKey(context.Background(), "k", func(context.Context) (int, error) { <-end; return 0, nil })
		synctest.Wait()
		ctx, cancel := context.WithCancel(t.Context())
		p.GoKey(ctx, "k", check.Value(0))
		var accepted atomic.Bool
		go func() { p.GoKey(context.Background(), "k", check.Value(1)); accepted.Store(true) }()
		synctest.Wait()
		if accepted.Load() {
			t.Fatal("a full queue accepted a task")
		}
		cancel()
		synctest.Wait()
		if !accepted.Load() {
			t.Fatal("the caller did not get the place")
		}
		close(end)
		check.Shutdown(t, p)
	})
}

// The order of a key survives when tasks in the middle, at the front and at the end leave.
func TestCanceledTasksKeepTheOrderOfTheirKey(t *testing.T) {
	for mask := range 1 << 5 {
		for _, busy := range []bool{true, false} {
			check.Bubble(t, fmt.Sprintf("%05b, with a busy key: %v", mask, busy), func(t *testing.T) {
				p := pool.New("p", pool.Policy{Workers: 1, Queue: 20})
				end := make(chan struct{})
				block := func(context.Context) (int, error) { <-end; return 0, nil }
				if busy {
					p.GoKey(context.Background(), "k", block)
				} else {
					p.Go(context.Background(), block)
				}
				var order, want []int
				ctx, cancel := context.WithCancel(t.Context())
				add := func(i int, ctx context.Context) {
					p.GoKey(ctx, "k", func(context.Context) (int, error) { order = append(order, i); return i, nil })
				}
				for i := range 5 {
					if mask&(1<<i) != 0 {
						add(i, ctx)
					} else {
						add(i, context.Background())
						want = append(want, i)
					}
				}
				synctest.Wait()
				cancel()
				synctest.Wait()
				if got := p.Stats().Queued; got != len(want) {
					t.Fatalf("%d tasks wait, want %d", got, len(want))
				}
				add(5, context.Background()) // after what is left
				close(end)
				check.Shutdown(t, p)
				if want = append(want, 5); !slices.Equal(order, want) {
					t.Fatalf("got the order %v, want %v", order, want)
				}
			})
		}
	}
}

// Shutdown returns nil only after a task that just left the queue has its result too.
func TestShutdownWaitsForACanceledTask(t *testing.T) {
	for range 2000 {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 2})
		end := make(chan struct{})
		p.Go(context.Background(), func(context.Context) (int, error) { <-end; return 0, nil })
		ctx, cancel := context.WithCancel(context.Background())
		task := p.Go(ctx, check.Value(1))
		go cancel()
		go close(end)
		check.Nil(t, p.Shutdown(context.Background()))
		done, stop := context.WithCancel(context.Background())
		stop()
		// A context that has ended shows if the result is there, because Wait looks at it first.
		if _, err := task.WaitContext(done); err != nil && !errors.Is(err, tick.ErrNotStarted) {
			t.Fatalf("the task has no result: %v", err)
		}
		if s := p.Stats(); s.Completed+s.Dropped != 2 {
			t.Fatalf("got %+v", s)
		}
	}
}

// The context of a service lives for months. It must not keep the tasks that have run.
func TestContextForgetsATaskThatHasRun(t *testing.T) {
	p := pool.New("p", pool.Policy{Workers: 1, Queue: 8})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	end := make(chan struct{})
	p.Go(context.Background(), func(context.Context) (int, error) { <-end; return 0, nil })
	var collected atomic.Int64
	for range 8 {
		big := new([1 << 16]byte)
		runtime.AddCleanup(big, func(int) { collected.Add(1) }, 0)
		p.Go(ctx, func(context.Context) (int, error) { return int(big[0]), nil })
	}
	close(end)
	check.Shutdown(t, p)
	collectUntil(t, func() bool { return collected.Load() == 8 })
}

// A caller waits for a key, and the last task of that key leaves the queue. The caller must
// still get a free worker as soon as the key is free, although the queue is full.
func TestCallerOfAKeyWhoseLastTaskLeft(t *testing.T) {
	check.Bubble(t, "runs when the key is free", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 3, Queue: 1})
		block := func(start func(f func(context.Context) (int, error))) (release func()) {
			end := make(chan struct{})
			start(func(context.Context) (int, error) { <-end; return 0, nil })
			synctest.Wait()
			return func() { close(end); synctest.Wait() }
		}
		endA := block(func(f func(context.Context) (int, error)) { p.GoKey(context.Background(), "a", f) })
		endB := block(func(f func(context.Context) (int, error)) { p.GoKey(context.Background(), "b", f) })
		endOther := block(func(f func(context.Context) (int, error)) { p.Go(context.Background(), f) })

		ctx, cancel := context.WithCancel(t.Context())
		p.GoKey(ctx, "a", check.Value(1)) // it has the only place
		go p.GoKey(context.Background(), "b", check.Value(1))
		synctest.Wait()
		var ran atomic.Bool
		go p.GoKey(context.Background(), "a", func(context.Context) (int, error) { ran.Store(true); return 1, nil })
		synctest.Wait()

		endOther() // a worker is free, but both callers wait for a busy key
		cancel()   // the caller of b gets the place
		synctest.Wait()
		endA()
		if !ran.Load() {
			t.Error("the key and a worker are free, but the caller still waits")
		}
		endB()
		check.Shutdown(t, p)
	})
}

// Many tasks come and leave while a worker is stuck. The queue must not grow with them.
func TestCanceledTasksUseNoMemory(t *testing.T) {
	for name, start := range map[string]func(ctx context.Context, p *pool.Pool){
		"Go": func(ctx context.Context, p *pool.Pool) {
			p.Go(ctx, func(context.Context) (int, error) { return 1, nil })
		},
		"GoKey": func(ctx context.Context, p *pool.Pool) {
			p.GoKey(ctx, 1, func(context.Context) (int, error) { return 1, nil })
		},
	} {
		check.Bubble(t, name, func(t *testing.T) {
			p := pool.New("p", pool.Policy{Workers: 1, Queue: 10})
			end := make(chan struct{})
			p.GoKey(context.Background(), 1, func(context.Context) (int, error) { <-end; return 0, nil })
			live := p.Go(context.Background(), check.Value(7)) // it stays in front, and a gap behind it
			heap := func() uint64 {
				runtime.GC()
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				return m.HeapAlloc
			}
			before := heap()
			for range 80_000 {
				ctx, cancel := context.WithCancel(t.Context())
				start(ctx, p)
				cancel()
				synctest.Wait()
			}
			if after := heap(); after > before+1<<20 {
				t.Errorf("the pool keeps %d KB more", (after-before)>>10)
			}
			close(end)
			got, err := live.Wait()
			check.Nil(t, err)
			if got != 7 {
				t.Fatalf("got %d", got)
			}
			check.Shutdown(t, p)
		})
	}
}

// Contexts end while workers take the tasks, callers wait and the pool shuts down. Each
// task must get exactly one result, and the counts must add up.
func TestCancelStorm(t *testing.T) {
	for range 30 {
		p := pool.New("p", pool.Policy{Workers: 3, Queue: 5})
		var ran, refused, canceled atomic.Int64
		const callers, each = 16, 50
		var wg sync.WaitGroup
		for c := range callers {
			wg.Go(func() {
				for i := range each {
					ctx, cancel := context.WithCancel(context.Background())
					f := func(context.Context) (int, error) { ran.Add(1); runtime.Gosched(); return 1, nil }
					var task *tick.Task[int]
					if c%2 == 0 {
						task = p.GoKey(ctx, i%3, f)
					} else {
						task = p.Go(ctx, f)
					}
					if i%3 == 0 {
						runtime.Gosched()
					}
					if i%2 == 0 {
						cancel()
					}
					if _, err := task.Wait(); err == nil {
						cancel()
					} else {
						if !errors.Is(err, tick.ErrNotStarted) {
							t.Error(err)
						}
						if errors.Is(err, pool.ErrClosed) {
							refused.Add(1)
						} else {
							canceled.Add(1)
						}
						cancel()
					}
				}
			})
		}
		wg.Wait()
		check.Nil(t, p.Shutdown(context.Background()))
		s := p.Stats()
		if s.Queued != 0 || s.Running != 0 || s.Completed != ran.Load() || s.Accepted != s.Completed+s.Dropped ||
			s.Dropped+s.Refused != canceled.Load()+refused.Load() || s.Accepted+s.Refused != callers*each {
			t.Fatalf("%+v do not add up: ran %d, canceled %d, refused %d", s, ran.Load(), canceled.Load(), refused.Load())
		}
	}
}
