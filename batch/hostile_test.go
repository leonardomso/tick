package batch_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"weak"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/batch"
	"github.com/leonardomso/tick/internal/check"
)

// doAll calls Do for the items 0 to n-1, one after the other, and returns when
// all of them wait or have ended. The results are complete after Wait.
func doAll(ctx context.Context, b *batch.Batcher[int, int], n int) (values []int, errs []error, wg *sync.WaitGroup) {
	values, errs, wg = make([]int, n), make([]error, n), &sync.WaitGroup{}
	for i := range n {
		wg.Go(func() { values[i], errs[i] = b.Do(ctx, i) })
		synctest.Wait()
	}
	return values, errs, wg
}

func TestBatcherHostileSlices(t *testing.T) {
	var kept [][]int
	for name, f := range map[string]func(context.Context, []int) ([]int, error){
		"returns its items": func(_ context.Context, items []int) ([]int, error) { return items, nil },
		"changes its items after the copy": func(_ context.Context, items []int) ([]int, error) {
			out := slices.Clone(items)
			clear(items)
			return out, nil
		},
		"appends to its items": func(_ context.Context, items []int) ([]int, error) {
			_ = append(items, -1, -2, -3)
			return items, nil
		},
		"keeps its items": func(_ context.Context, items []int) ([]int, error) {
			for _, old := range kept {
				for i := range old {
					old[i] = -1
				}
			}
			kept = append(kept, items)
			return slices.Clone(items), nil
		},
		"returns a slice with more room": func(_ context.Context, items []int) ([]int, error) {
			return append(make([]int, 0, 100), items...), nil
		},
	} {
		check.Bubble(t, name, func(t *testing.T) {
			b := batch.New("b", f, batch.Policy{MaxSize: 3, MaxWait: time.Second, Limit: 1})
			defer check.Shutdown(t, b)
			for range 4 {
				values, errs, wg := doAll(t.Context(), b, 7)
				wg.Wait()
				check.Nil(t, errors.Join(errs...))
				if !slices.Equal(values, []int{0, 1, 2, 3, 4, 5, 6}) {
					t.Fatalf("got %v", values)
				}
			}
		})
	}
	for name, f := range map[string]func(context.Context, []int) ([]int, error){
		"returns nil":         func(context.Context, []int) ([]int, error) { return nil, nil },
		"returns too few":     func(_ context.Context, items []int) ([]int, error) { return items[1:], nil },
		"returns too many":    func(_ context.Context, items []int) ([]int, error) { return append(items, 1), nil },
		"fails with a result": func(_ context.Context, items []int) ([]int, error) { return items, check.ErrBoom },
	} {
		check.Bubble(t, name, func(t *testing.T) {
			b := batch.New("b", f, batch.Policy{MaxSize: 2, MaxWait: time.Second, Limit: 1})
			defer check.Shutdown(t, b)
			values, errs, wg := doAll(t.Context(), b, 4)
			wg.Wait()
			for i, err := range errs {
				if err == nil || values[i] != 0 {
					t.Fatalf("caller %d got %d, %v", i, values[i], err)
				}
				check.NotIs(t, err, tick.ErrNotStarted)
			}
		})
	}
}

func TestBatcherHostileHooks(t *testing.T) {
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
					b := batch.New("b", func(_ context.Context, items []int) ([]int, error) {
						if items[0] == 0 {
							panic("batch")
						}
						return items, nil
					}, batch.Policy{MaxSize: 1, Limit: 1})
					for range 5 {
						if _, err := b.Do(tick.WithHook(t.Context(), hook), 0); err == nil {
							t.Fatal("the failure is lost")
						}
					}
					v, err := b.Do(t.Context(), 1) // the limit is free again
					check.Nil(t, err)
					if v != 1 {
						t.Fatalf("got %d", v)
					}
					check.Shutdown(t, b)
				})
			})
		}
	}
}

func TestBatcherExtremeSettings(t *testing.T) {
	echo := func(_ context.Context, items []int) ([]int, error) { return items, nil }
	check.Bubble(t, "the largest values", func(t *testing.T) {
		b := batch.New("b", echo, batch.Policy{MaxSize: math.MaxInt, MaxWait: math.MaxInt64, Limit: math.MaxInt})
		start := time.Now()
		values, errs, wg := doAll(t.Context(), b, 5)
		time.Sleep(1000 * time.Hour)
		check.Nil(t, b.Shutdown(t.Context())) // only this can start the batch
		wg.Wait()
		check.Elapsed(t, start, 1000*time.Hour)
		check.Nil(t, errors.Join(errs...))
		if !slices.Equal(values, []int{0, 1, 2, 3, 4}) {
			t.Fatalf("got %v", values)
		}
	})
	check.Bubble(t, "the smallest values", func(t *testing.T) {
		b := batch.New("b", echo, batch.Policy{MaxSize: 1, MaxWait: time.Microsecond, Limit: 1})
		defer check.Shutdown(t, b)
		for i := range 50 {
			v, err := b.Do(t.Context(), i)
			check.Nil(t, err)
			if v != i {
				t.Fatalf("got %d, want %d", v, i)
			}
		}
	})
	for _, f := range []func(){
		func() { batch.New("b", echo, batch.Policy{MaxSize: math.MinInt, Limit: 1}) },
		func() { batch.New("b", echo, batch.Policy{MaxSize: 1, MaxWait: math.MinInt64, Limit: 1}) },
		func() { batch.New("b", echo, batch.Policy{MaxSize: 1, Limit: math.MinInt}) },
	} {
		check.Panics(t, f)
	}
}

// TestBatcherCallersLeave ends the context of some callers at each moment in the
// life of a batch. The others must get their own results.
func TestBatcherCallersLeave(t *testing.T) {
	for _, moment := range []string{"before", "open", "ready", "running"} {
		for leavers := range 1 << 3 {
			check.Bubble(t, fmt.Sprintf("%s, callers %03b", moment, leavers), func(t *testing.T) {
				var got []int
				b := batch.New("b", func(_ context.Context, items []int) ([]int, error) {
					if len(items) == 0 {
						t.Error("called without an item")
					}
					time.Sleep(time.Minute)
					if items[0] != -1 {
						got = slices.Clone(items)
					}
					return items, nil
				}, batch.Policy{MaxSize: 3, MaxWait: time.Second, Limit: 1})
				if moment == "ready" { // the limit is in use
					for range 3 {
						go func() { _, _ = b.Do(t.Context(), -1) }()
					}
					synctest.Wait()
				}
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				if moment == "before" {
					cancel(check.ErrBoom)
				}
				var wg sync.WaitGroup
				errs, values := make([]error, 3), make([]int, 3)
				n := 3
				if moment == "open" {
					n = 2 // one item less than a full batch
				}
				var want []int
				for i := range n {
					leaves := leavers>>i&1 == 1
					if !leaves || moment == "running" {
						want = append(want, i)
					}
					wg.Go(func() {
						if leaves {
							values[i], errs[i] = b.Do(ctx, i)
						} else {
							values[i], errs[i] = b.Do(t.Context(), i)
						}
					})
					synctest.Wait()
				}
				cancel(check.ErrBoom)
				wg.Wait()
				check.Shutdown(t, b)
				for i := range n {
					if leavers>>i&1 == 0 {
						check.Nil(t, errs[i])
						if values[i] != i {
							t.Fatalf("caller %d got %d", i, values[i])
						}
						continue
					}
					check.Is(t, errs[i], check.ErrBoom)
					check.Is(t, errs[i], context.Canceled)
					if errors.Is(errs[i], tick.ErrNotStarted) == (moment == "running") {
						t.Fatalf("caller %d got %v", i, errs[i])
					}
				}
				if !slices.Equal(got, want) {
					t.Fatalf("the function got %v, want %v", got, want)
				}
			})
		}
	}
}

func TestBatcherCallsItself(t *testing.T) {
	check.Bubble(t, "and a Shutdown that stops waiting ends both", func(t *testing.T) {
		var b *batch.Batcher[int, int]
		var inner error
		b = batch.New("b", func(ctx context.Context, items []int) ([]int, error) {
			if items[0] == 0 {
				_, inner = b.Do(ctx, 1) // waits for the slot of its own batch
			}
			return items, nil
		}, batch.Policy{MaxSize: 1, Limit: 1})
		_, errs, wg := doAll(t.Context(), b, 1)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		// The outer batch finished, and the caller of the inner one had left.
		check.Nil(t, b.Shutdown(ctx))
		wg.Wait()
		check.Nil(t, errs[0])
		check.Is(t, inner, batch.ErrClosed)
		check.Is(t, inner, tick.ErrNotStarted)
	})
}

func TestBatcherLateTimer(t *testing.T) {
	check.Bubble(t, "a batch that was full does not shorten the wait of the next one", func(t *testing.T) {
		b := batch.New("b", func(_ context.Context, items []int) ([]int, error) { return items, nil }, batch.Policy{
			MaxSize: 2,
			MaxWait: time.Second,
			Limit:   4,
		})
		defer check.Shutdown(t, b)
		go func() { _, _ = b.Do(t.Context(), 1) }()
		time.Sleep(time.Second - time.Nanosecond)
		_, err := b.Do(t.Context(), 2) // full, just before the timer
		check.Nil(t, err)
		start := time.Now()
		_, err = b.Do(t.Context(), 3)
		check.Nil(t, err)
		check.Elapsed(t, start, time.Second)
	})
	t.Run("a timer that gets the lock too late does not shorten it either", func(t *testing.T) {
		const wait = 50 * time.Microsecond
		b := batch.New("b", func(_ context.Context, items []int) ([]int, error) { return items, nil }, batch.Policy{MaxSize: 2, MaxWait: wait, Limit: 4})
		defer check.Shutdown(t, b)
		for i := range 400 {
			var wg sync.WaitGroup
			wg.Go(func() { _, _ = b.Do(t.Context(), 1) })
			// Fill the batch at about the moment at which its timer fires.
			for end := time.Now().Add(wait + time.Duration(i%40)*time.Microsecond); time.Now().Before(end); {
				runtime.Gosched()
			}
			_, _ = b.Do(t.Context(), 2)
			wg.Wait()
			start := time.Now()
			_, _ = b.Do(t.Context(), 3)
			if got := time.Since(start); got < wait {
				t.Fatalf("after %d rounds a batch waited only %v", i, got)
			}
		}
	})
}

// TestBatcherStress runs everything at the same time, and then counts.
func TestBatcherStress(t *testing.T) {
	check.CaptureLogs(t)
	for range 60 {
		size, limit := 1+rand.IntN(5), 1+rand.IntN(3)
		var running atomic.Int64
		var mu sync.Mutex
		calls := map[int]int{}
		b := batch.New("b", func(ctx context.Context, items []int) ([]int, error) {
			if n := running.Add(1); n > int64(limit) {
				t.Errorf("%d batches run, and the limit is %d", n, limit)
			}
			defer running.Add(-1)
			if len(items) == 0 || len(items) > size {
				t.Errorf("a batch has %d items", len(items))
			}
			mu.Lock()
			for _, i := range items {
				calls[i]++
			}
			mu.Unlock()
			switch rand.IntN(12) {
			case 0:
				panic("p")
			case 1:
				runtime.Goexit()
			case 2:
				return nil, check.ErrBoom
			case 3:
				time.Sleep(time.Duration(rand.IntN(50)) * time.Microsecond)
				return items, ctx.Err()
			}
			return items, nil
		}, batch.Policy{MaxSize: size, MaxWait: time.Duration(rand.IntN(40)) * time.Microsecond, Limit: tick.Limit(limit)})
		errs := make([]error, 200)
		var wg sync.WaitGroup
		for c := range 10 {
			wg.Go(func() {
				for i := c; i < len(errs); i += 10 {
					ctx, cancel := context.WithCancel(context.Background())
					if rand.IntN(4) == 0 {
						go cancel()
					}
					v, err := b.Do(ctx, i)
					cancel()
					if err == nil && v != i {
						t.Errorf("Do(%d) = %d", i, v)
					}
					errs[i] = err
				}
			})
		}
		for range 2 {
			wg.Go(func() {
				time.Sleep(time.Duration(rand.IntN(400)) * time.Microsecond)
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(rand.IntN(50))*time.Microsecond)
				defer cancel()
				_ = b.Shutdown(ctx)
				if n := running.Load(); n != 0 {
					t.Errorf("Shutdown returned while %d batches ran", n)
				}
			})
		}
		wg.Wait()
		for i, err := range errs {
			switch refused := errors.Is(err, tick.ErrNotStarted); {
			case calls[i] == 1 && !refused, calls[i] == 0 && refused:
			case calls[i] == 0 && errors.Is(err, context.Canceled):
				// The caller left a batch that was about to start, and then
				// Shutdown dropped it. Nobody knew that when the caller left.
			default:
				t.Fatalf("item %d was in %d calls, and its caller got %v", i, calls[i], err)
			}
		}
	}
}

func TestBatcherReleasesAnItem(t *testing.T) {
	t.Run("as soon as its caller leaves, also while the service hangs", func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		b := batch.New("b", func(_ context.Context, items []*[1 << 16]byte) ([]int, error) {
			close(started)
			<-release
			return make([]int, len(items)), nil
		}, batch.Policy{MaxSize: 1, Limit: 1})
		defer check.Shutdown(t, b)
		defer close(release)
		go func() { _, _ = b.Do(t.Context(), nil) }()
		<-started
		const callers = 10
		var freed atomic.Int64
		for range callers {
			ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
			item := new([1 << 16]byte)
			runtime.AddCleanup(item, func(int) { freed.Add(1) }, 0)
			_, err := b.Do(ctx, item)
			cancel()
			check.Is(t, err, tick.ErrNotStarted)
		}
		for range 100 {
			runtime.GC()
			time.Sleep(time.Millisecond)
			if freed.Load() == callers {
				return
			}
		}
		t.Fatalf("%d of %d items are free", freed.Load(), callers)
	})
}

func TestBatcherForgetsABatch(t *testing.T) {
	check.Bubble(t, "that all its callers have left, also while the service hangs", func(t *testing.T) {
		release := make(chan struct{})
		b := batch.New("b", func(_ context.Context, items []int) ([]int, error) { <-release; return items, nil }, batch.Policy{MaxSize: 2, Limit: 1})
		defer check.Shutdown(t, b)
		defer close(release)
		go func() { _, _ = b.Do(t.Context(), 0) }()
		synctest.Wait()
		hooks := make([]weak.Pointer[tick.Hook], 10) // a batch keeps the hook of its first caller
		for i := range hooks {
			hook := &tick.Hook{Panicked: func(context.Context, *tick.PanicError) {}}
			hooks[i] = weak.Make(hook)
			ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), hook))
			_, errs, wg := doAll(ctx, b, 2)
			cancel()
			wg.Wait()
			check.Is(t, errs[0], tick.ErrNotStarted)
			check.Is(t, errs[1], tick.ErrNotStarted)
		}
		runtime.GC()
		kept := 0
		for _, hook := range hooks {
			if hook.Value() != nil {
				kept++
			}
		}
		if kept != 0 {
			t.Fatalf("%d of %d batches are still there", kept, len(hooks))
		}
	})
	check.Bubble(t, "and no other one", func(t *testing.T) {
		release := make(chan struct{})
		var got [][]int
		b := batch.New("b", func(_ context.Context, items []int) ([]int, error) {
			<-release
			got = append(got, slices.Clone(items))
			return items, nil
		}, batch.Policy{MaxSize: 2, Limit: 1})
		defer check.Shutdown(t, b)
		go func() { _, _ = b.Do(t.Context(), 0) }()
		synctest.Wait()
		// The batches that wait are {1, 2}, {3, 4}, {5, 6} and {7, 8}.
		var wg sync.WaitGroup
		leave, cancel := context.WithCancel(t.Context())
		for i := 1; i <= 8; i++ {
			leaves := i == 3 || i == 4 || i == 5 || i == 7 || i == 8
			wg.Go(func() {
				ctx := t.Context()
				if leaves {
					ctx = leave
				}
				v, err := b.Do(ctx, i)
				if leaves {
					check.Is(t, err, tick.ErrNotStarted)
				} else if v != i || err != nil {
					t.Errorf("Do(%d) = %d, %v", i, v, err)
				}
			})
			synctest.Wait()
		}
		cancel()
		synctest.Wait()
		close(release)
		wg.Wait()
		if want := [][]int{{0}, {1, 2}, {6}}; !slices.EqualFunc(got, want, slices.Equal) {
			t.Fatalf("calls %v, want %v", got, want)
		}
	})
}
