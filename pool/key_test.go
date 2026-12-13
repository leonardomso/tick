package pool_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/pool"
)

func TestPoolKeys(t *testing.T) {
	check.Bubble(t, "one key runs in order, and other keys at the same time", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 3, Queue: 10})
		var o order
		start := time.Now()
		for _, name := range []string{"a1", "a2", "b1", "a3"} {
			p.GoKey(t.Context(), name[:1], o.task(name, time.Second))
			synctest.Wait()
		}
		p.Go(t.Context(), o.task("none", time.Second)) // the third worker is free
		synctest.Wait()
		o.want(t, "a1", "b1", "none")
		statsWant(t, p, pool.Stats{Running: 3, Queued: 2})
		check.Shutdown(t, p)
		check.Elapsed(t, start, 3*time.Second)
		o.want(t, "a1", "b1", "none", "a2", "a3")
	})

	check.Bubble(t, "a busy key holds back nobody, also with a full queue", func(t *testing.T) {
		for queue := range 3 {
			p := pool.New("p", pool.Policy{Workers: 2, Queue: queue})
			release := make(chan struct{})
			block := func(context.Context) (int, error) { <-release; return 1, nil }
			p.GoKey(t.Context(), "busy", block)
			for range queue {
				p.GoKey(t.Context(), "busy", check.Value(1))
			}
			_, err := p.TryGoKey(t.Context(), "busy", check.Value(1))
			check.Is(t, err, pool.ErrFull)
			var waiting sync.WaitGroup
			for range 3 {
				waiting.Go(func() { _, late := p.GoKey(t.Context(), "busy", check.Value(1)).Wait(); check.Nil(t, late) })
			}
			synctest.Wait()
			for i := range 10 { // one after another on the second worker
				_, err = p.Go(t.Context(), check.Value(1)).Wait()
				check.Nil(t, err)
				_, err = p.GoKey(t.Context(), i, check.Value(1)).Wait()
				check.Nil(t, err)
			}
			statsWant(t, p, pool.Stats{Running: 1, Queued: queue, Completed: 20})
			close(release)
			waiting.Wait()
			check.Shutdown(t, p)
		}
	})

	check.Bubble(t, "a caller with a busy key lets the others go first, and then has its turn", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 2, Queue: 0})
		var o order
		p.GoKey(t.Context(), "a", o.task("a1", 10*time.Second))
		synctest.Wait()
		p.Go(t.Context(), o.task("x", time.Second))
		for _, name := range []string{"a2", "a3", "b1", "c1", "b2"} {
			go p.GoKey(t.Context(), name[:1], o.task(name, 2*time.Second))
			synctest.Wait()
		}
		o.want(t, "a1", "x")
		time.Sleep(20 * time.Second)
		check.Shutdown(t, p)
		o.want(t, "a1", "x", "b1", "c1", "b2", "a2", "a3")
	})

	check.Bubble(t, "callers of one key are served in order, and can leave", func(t *testing.T) {
		for queue := range 3 {
			for leaves := range 6 {
				p := pool.New("p", pool.Policy{Workers: 2, Queue: queue})
				var o order
				var want []string
				leave := func() {}
				for i := range 8 {
					ctx, name := t.Context(), strconv.Itoa(i)
					if i == leaves+1 {
						ctx, leave = context.WithCancel(ctx)
					} else {
						want = append(want, name)
					}
					go p.GoKey(ctx, "k", o.task(name, time.Second))
					synctest.Wait()
				}
				_, err := p.Go(t.Context(), check.Value(1)).Wait() // goes by all the callers
				check.Nil(t, err)
				leave()
				synctest.Wait()
				_, err = p.Go(t.Context(), check.Value(1)).Wait()
				check.Nil(t, err)
				time.Sleep(time.Minute)
				check.Shutdown(t, p)
				o.want(t, want...)
			}
		}
	})

	check.Bubble(t, "a caller that leaves does not hide the next ones", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 2, Queue: 0})
		defer check.Shutdown(t, p)
		p.GoKey(t.Context(), "a", check.After(time.Hour))
		p.Go(t.Context(), check.After(time.Second))
		ctx, leave := context.WithCancel(t.Context())
		go p.GoKey(ctx, "a", check.Value(1))
		time.Sleep(2 * time.Second) // the pool has looked at this caller, and one worker is free
		p.Go(t.Context(), check.After(time.Second))
		start := time.Now()
		next := make(chan error, 1)
		go func() { _, err := p.Go(t.Context(), check.Value(1)).Wait(); next <- err }()
		synctest.Wait()
		leave()
		check.Nil(t, <-next)
		check.Elapsed(t, start, time.Second)
	})

	check.Bubble(t, "a caller runs when its key is free, also if another key has the only place", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 3, Queue: 1})
		var o order
		release := make(chan struct{})
		p.GoKey(t.Context(), "b", func(context.Context) (int, error) { <-release; return 1, nil })
		p.GoKey(t.Context(), "a", o.task("a1", time.Second))
		p.GoKey(t.Context(), "a", o.task("a2", time.Second))
		for _, name := range []string{"a3", "b2", "a4"} {
			go p.GoKey(t.Context(), name[:1], o.task(name, time.Second))
			synctest.Wait()
		}
		_, err := p.Go(t.Context(), check.Value(1)).Wait() // the pool now looks at all the callers
		check.Nil(t, err)
		time.Sleep(time.Minute)
		o.want(t, "a1", "a2", "a3", "a4")
		close(release)
		check.Shutdown(t, p)
		o.want(t, "a1", "a2", "a3", "a4", "b2")
	})

	check.Bubble(t, "the next task runs after each ending of the one before it", func(t *testing.T) {
		for _, workers := range []int{1, 3} {
			p := pool.New("p", pool.Policy{Workers: workers, Queue: 10})
			var r check.Reports
			ctx := tick.WithHook(t.Context(), r.Hook())
			for _, end := range endings() {
				task := p.GoKey(ctx, "k", end.f)
				next := p.GoKey(ctx, "k", check.Value(1))
				_, err := task.Wait()
				end.check(t, err)
				_, err = next.Wait()
				check.Nil(t, err)
			}
			check.Shutdown(t, p)
		}
	})

	check.Bubble(t, "a cancel stops only its own task, in the queue and while it runs", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 2, Queue: 10})
		defer check.Shutdown(t, p)
		ctx, cancel := context.WithCancel(t.Context())
		running := p.GoKey(ctx, "k", check.UntilCanceled)
		queued := p.GoKey(ctx, "k", func(context.Context) (int, error) { t.Error("ran"); return 0, nil })
		last := p.GoKey(t.Context(), "k", check.Value(1))
		synctest.Wait()
		cancel()
		_, err := running.Wait()
		check.Is(t, err, context.Canceled)
		check.NotIs(t, err, tick.ErrNotStarted)
		_, err = queued.Wait()
		check.Is(t, err, context.Canceled)
		check.Is(t, err, tick.ErrNotStarted)
		_, err = last.Wait()
		check.Nil(t, err)
	})

	check.Bubble(t, "a task can start a later one of its key, and waits for it only until its context ends", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 2, Queue: 2})
		defer check.Shutdown(t, p)
		var later *tick.Task[int]
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := p.GoKey(ctx, "k", func(ctx context.Context) (int, error) {
			later = p.GoKey(t.Context(), "k", check.Value(7))
			return later.WaitContext(ctx)
		}).Wait()
		check.Is(t, err, context.DeadlineExceeded)
		v, err := later.Wait()
		check.Nil(t, err)
		if v != 7 {
			t.Fatalf("got %d", v)
		}
	})

	check.Bubble(t, "refuses as Go and TryGo do", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		ended, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := p.GoKey(ended, "k", check.Value(1)).Wait()
		check.Is(t, err, tick.ErrNotStarted)
		task, err := p.TryGoKey(ended, "k", check.Value(1))
		check.Is(t, err, context.Canceled)
		check.Shutdown(t, p)
		_, closed := p.GoKey(t.Context(), "k", check.Value(1)).Wait()
		check.Is(t, closed, pool.ErrClosed)
		closedTask, closed := p.TryGoKey(t.Context(), "k", check.Value(1))
		check.Is(t, closed, pool.ErrClosed)
		check.Is(t, closed, tick.ErrNotStarted)
		if task != nil || closedTask != nil {
			t.Fatal("got a task and an error")
		}
	})
}

func TestPoolKeysShutdown(t *testing.T) {
	check.Bubble(t, "finishes the tasks that wait for their key", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 3, Queue: 10})
		var o order
		start := time.Now()
		for _, name := range []string{"a1", "a2", "a3", "b1", "b2"} {
			p.GoKey(t.Context(), name[:1], o.task(name, time.Second))
		}
		check.Shutdown(t, p)
		check.Elapsed(t, start, 3*time.Second)
		statsWant(t, p, pool.Stats{Completed: 5})
	})
	check.Bubble(t, "drops them when its context ends, and says so", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 2, Queue: 10})
		running := p.GoKey(t.Context(), "k", func(ctx context.Context) (int, error) { <-ctx.Done(); return 1, nil })
		var dropped [3]*tick.Task[int]
		for i := range dropped {
			dropped[i] = p.GoKey(t.Context(), "k", func(context.Context) (int, error) { t.Error("ran"); return 0, nil })
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		check.Is(t, p.Shutdown(ctx), context.DeadlineExceeded)
		_, err := running.Wait()
		check.Nil(t, err)
		for _, task := range dropped {
			_, err = task.Wait()
			check.Is(t, err, pool.ErrClosed)
			check.Is(t, err, tick.ErrNotStarted)
		}
		statsWant(t, p, pool.Stats{Completed: 1})
	})
	check.Bubble(t, "refuses a caller who waits for a busy key", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 2, Queue: 0})
		p.GoKey(t.Context(), "k", check.After(time.Second))
		result := make(chan error, 1)
		go func() { _, err := p.GoKey(t.Context(), "k", check.Value(1)).Wait(); result <- err }()
		synctest.Wait()
		check.Shutdown(t, p)
		check.Is(t, <-result, pool.ErrClosed)
	})
}

// together reports whether tasks with the keys a and b run at the same time.
func together[A, B comparable](t *testing.T, a A, b B) bool {
	t.Helper()
	p := pool.New("p", pool.Policy{Workers: 2, Queue: 2})
	p.GoKey(t.Context(), a, check.After(time.Second))
	p.GoKey(t.Context(), b, check.After(time.Second))
	synctest.Wait()
	running := p.Stats().Running
	check.Shutdown(t, p)
	try := pool.New("p", pool.Policy{Workers: 2, Queue: 2}) // and the same with TryGoKey
	_, errA := try.TryGoKey(t.Context(), a, check.After(time.Second))
	_, errB := try.TryGoKey(t.Context(), b, check.After(time.Second))
	check.Nil(t, errors.Join(errA, errB))
	synctest.Wait()
	if got := try.Stats().Running; got != running {
		t.Errorf("%d tasks of GoKey run, and %d of TryGoKey", running, got)
	}
	check.Shutdown(t, try)
	return running == 2
}

type (
	customer int
	order2   int
	pair     struct {
		name string
		v    any
	}
)

func TestPoolKeyTypes(t *testing.T) {
	check.Bubble(t, "keys are equal if their type and value are", func(t *testing.T) {
		n, m := 1, 1
		for name, got := range map[string]bool{
			"customer and order":       together(t, customer(1), order2(1)),
			"int and int64":            together(t, 1, int64(1)),
			"int and string":           together(t, 1, "1"),
			"two pointers":             together(t, &n, &m),
			"two structs":              together(t, pair{"a", 1}, pair{"a", "1"}),
			"nil and nil pointer":      together[any](t, nil, (*int)(nil)),
			"NaN":                      together(t, math.NaN(), math.NaN()),
			"NaN in an interface":      together[any, any](t, math.NaN(), math.NaN()),
			"NaN in a struct":          together(t, pair{"a", math.NaN()}, pair{"a", math.NaN()}),
			"a complex number of NaNs": together(t, complex(math.NaN(), 0), complex(math.NaN(), 0)),
		} {
			if !got {
				t.Errorf("%s: one waits for the other", name)
			}
		}
		for name, got := range map[string]bool{
			"int":                  together(t, 1, 1),
			"string":               together(t, "1", strconv.Itoa(1)),
			"pointer":              together(t, &n, &n),
			"struct":               together(t, pair{"a", 1}, pair{"a", 1}),
			"nil":                  together[any, any](t, nil, nil),
			"empty struct":         together(t, struct{}{}, struct{}{}),
			"0 and -0":             together(t, 0.0, math.Copysign(0, -1)),
			"int in an interface":  together[any](t, 1, 1),
			"error in two wrapped": together[error, any](t, check.ErrBoom, check.ErrBoom),
		} {
			if got {
				t.Errorf("%s: both run at the same time", name)
			}
		}
	})
	check.Bubble(t, "a key that cannot be compared panics in the caller, and the pool goes on", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 2, Queue: 2})
		p.GoKey(t.Context(), any("busy"), check.After(time.Second))
		for _, key := range []any{[]int{1}, map[string]int{}, func() {}, pair{"a", []int{}}, [1]any{[]int{}}} {
			check.Panics(t, func() { p.GoKey(t.Context(), key, check.Value(1)) })
			check.Panics(t, func() { _, _ = p.TryGoKey(t.Context(), key, check.Value(1)) })
			_, err := p.GoKey(t.Context(), any("free"), check.Value(1)).Wait()
			check.Nil(t, err)
		}
		// NaN comes first, so == is false before it looks at the slice. Both answers are fine.
		func() {
			defer func() { _ = recover() }()
			_, err := p.GoKey(t.Context(), [2]any{math.NaN(), []int{}}, check.Value(1)).Wait()
			check.Nil(t, err)
		}()
		check.Panics(t, func() { p.GoKey(nil, "k", check.Value(1)) }) //nolint:staticcheck // this is the test
		check.Shutdown(t, p)
	})
}

func TestPoolForgetsKeys(t *testing.T) {
	ctx := context.Background()
	t.Run("a key without tasks costs no memory", func(t *testing.T) {
		memory := func() uint64 {
			runtime.GC()
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			return m.HeapAlloc
		}
		p := pool.New("p", pool.Policy{Workers: 4, Queue: 64})
		defer check.Shutdown(t, p)
		use := func(n int) {
			for i := range n {
				p.GoKey(ctx, i, check.Value(1))
				p.GoKey(ctx, math.NaN(), check.Value(1))
				_, _ = p.TryGoKey(ctx, math.NaN(), check.Value(1))
				if i%16 == 0 { // the queue is then empty, so that TryGoKey finds a place
					_, _ = p.Go(ctx, check.Value(1)).Wait()
				}
			}
			_, _ = p.GoKey(ctx, "last", check.Value(1)).Wait()
		}
		use(1000)
		before := memory()
		use(200_000)
		if after := memory(); after > before+1<<20 {
			t.Fatalf("the heap went from %d to %d bytes", before, after)
		}
	})
	// freed runs tasks on one worker, and fails unless the value that use registers is
	// garbage then. What use returns is kept.
	freed := func(name string, use func(p *pool.Pool, v *[1 << 16]byte) any) {
		t.Run(name, func(t *testing.T) {
			p := pool.New("p", pool.Policy{Workers: 1, Queue: 8})
			defer check.Shutdown(t, p)
			var free atomic.Bool
			start := func() any {
				v := new([1 << 16]byte)
				runtime.AddCleanup(v, func(int) { free.Store(true) }, 0)
				return use(p, v)
			}
			kept := start()
			for range 100 {
				if free.Load() {
					break
				}
				runtime.GC()
				time.Sleep(time.Millisecond)
			}
			if !free.Load() {
				t.Fatal("the pool keeps the value")
			}
			runtime.KeepAlive(kept)
		})
	}
	freed("tasks that are kept do not keep their key", func(p *pool.Pool, v *[1 << 16]byte) any {
		return [2]*tick.Task[int]{p.GoKey(ctx, v, check.Value(1)), p.GoKey(ctx, v, check.Value(1))}
	})
	freed("a task that is kept does not keep the next one of its key", func(p *pool.Pool, v *[1 << 16]byte) any {
		first := p.GoKey(ctx, "k", func(context.Context) (int, error) { time.Sleep(time.Millisecond); return 1, nil })
		p.GoKey(ctx, "k", check.Value(v))
		return first
	})
	freed("the pool does not keep the result of a task", func(p *pool.Pool, v *[1 << 16]byte) any {
		_, _ = p.Go(ctx, check.Value(v)).Wait()
		return nil
	})
	freed("the pool does not keep the result of a task with a key", func(p *pool.Pool, v *[1 << 16]byte) any {
		_, _ = p.GoKey(ctx, "k", check.Value(v)).Wait()
		return nil
	})
}

// TestPoolKeysStress checks the order and the limit of each key while everything
// happens at the same time.
func TestPoolKeysStress(t *testing.T) {
	check.CaptureLogs(t)
	const callers, keys = 6, 4
	ends := endings()
	for range 100 {
		workers, queue := 1+rand.IntN(4), rand.IntN(5)
		p := pool.New("p", pool.Policy{Workers: workers, Queue: queue})
		var running [keys]atomic.Int64
		var last [keys][callers]int // written by the tasks, so the race detector checks the order too
		var ran, good atomic.Int64
		var wg sync.WaitGroup
		for c := range callers {
			wg.Go(func() {
				for i := 1; i <= 40; i++ {
					end, key, pause := ends[rand.IntN(len(ends))], rand.IntN(keys), rand.IntN(4) == 0
					f := func(ctx context.Context) (int, error) {
						ran.Add(1)
						if running[key].Add(1) != 1 {
							t.Errorf("two tasks of key %d run", key)
						}
						defer running[key].Add(-1)
						if last[key][c] >= i {
							t.Errorf("caller %d: task %d of key %d ran after %d", c, i, key, last[key][c])
						}
						last[key][c] = i
						if pause {
							runtime.Gosched()
						}
						return end.f(ctx)
					}
					ctx, cancel := context.WithCancel(context.Background())
					if rand.IntN(5) == 0 {
						go cancel()
					}
					wait := func(task *tick.Task[int]) {
						wg.Go(func() {
							defer cancel()
							if _, err := task.Wait(); !errors.Is(err, tick.ErrNotStarted) {
								end.check(t, err)
								good.Add(1)
							}
						})
					}
					if rand.IntN(2) == 0 {
						wait(p.GoKey(ctx, key, f))
					} else if task, err := p.TryGoKey(ctx, key, f); err == nil {
						wait(task)
					} else {
						cancel()
					}
				}
			})
		}
		if rand.IntN(2) == 0 {
			wg.Go(func() {
				time.Sleep(time.Duration(rand.IntN(300)) * time.Microsecond)
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(rand.IntN(50))*time.Microsecond)
				defer cancel()
				_ = p.Shutdown(ctx)
			})
		}
		wg.Wait()
		_ = p.Shutdown(context.Background())
		s := p.Stats()
		if s.Completed+s.Failed != ran.Load() || ran.Load() != good.Load() || s.Running+s.Queued != 0 {
			t.Fatalf("%d tasks ran, %d of them were answered, and the counts are %+v", ran.Load(), good.Load(), s)
		}
	}
}

func ExamplePool_GoKey() {
	ctx := context.Background()
	workers := pool.New("events", pool.Policy{
		Workers: 8,
		Queue:   1000,
	})

	events := []string{"created", "paid", "sent"}
	for _, event := range events {
		workers.GoKey(ctx, "order 7", func(context.Context) (string, error) {
			fmt.Println(event)
			return event, nil
		})
	}

	fmt.Println(workers.Shutdown(ctx))
	// Output:
	// created
	// paid
	// sent
	// <nil>
}
