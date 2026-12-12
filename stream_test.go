package tick_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"math/rand/v2"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

// streamInts is the sequence 0, 1, ..., n-1.
func streamInts(n int) iter.Seq[int] {
	return func(yield func(int) bool) {
		for i := range n {
			if !yield(i) {
				return
			}
		}
	}
}

// streamEndless is the sequence 0, 1, 2, ... and counts what it gave.
func streamEndless(pulled *atomic.Int64) iter.Seq[int] {
	return func(yield func(int) bool) {
		for i := 0; ; i++ {
			pulled.Add(1)
			if !yield(i) {
				return
			}
		}
	}
}

func streamDouble(_ context.Context, n int) (int, error) { return n * 2, nil }

// streamDrain reads the whole stream. It fails the test if the stream yields
// anything after an error, or a value with one.
func streamDrain[R any](t *testing.T, seq iter.Seq2[R, error]) ([]R, error) {
	t.Helper()
	var vals []R
	var failure error
	for v, err := range seq {
		if failure != nil {
			t.Fatalf("the stream yielded %v, %v after the error %v", v, err, failure)
		}
		if err != nil {
			var zero R
			if !reflect.DeepEqual(v, zero) {
				t.Fatalf("the stream yielded %v with the error %v, want the zero value", v, err)
			}
			failure = err
			continue
		}
		vals = append(vals, v)
	}
	return vals, failure
}

func streamWant[R comparable](t *testing.T, got, want []R) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestStreamYieldsInOrder(t *testing.T) {
	check.Bubble(t, "order of items, not of time", func(t *testing.T) {
		seq := tick.Stream(context.Background(), 4, "double", streamInts(10), func(_ context.Context, n int) (int, error) {
			time.Sleep(time.Duration(10-n) * time.Millisecond) // later items finish first
			return n * 2, nil
		})
		got, err := streamDrain(t, seq)
		check.Nil(t, err)
		streamWant(t, got, []int{0, 2, 4, 6, 8, 10, 12, 14, 16, 18})
	})
	check.Bubble(t, "no items", func(t *testing.T) {
		got, err := streamDrain(t, tick.Stream(context.Background(), 2, "double", streamInts(0), streamDouble))
		check.Nil(t, err)
		streamWant(t, got, nil)
	})
}

func TestStreamLimit(t *testing.T) {
	check.Bubble(t, "at most limit calls run at once, and limit do", func(t *testing.T) {
		var running, highest atomic.Int64
		seq := tick.Stream(context.Background(), 3, "work", streamInts(12), func(_ context.Context, n int) (int, error) {
			now := running.Add(1)
			for old := highest.Load(); now > old && !highest.CompareAndSwap(old, now); old = highest.Load() {
			}
			time.Sleep(time.Millisecond)
			running.Add(-1)
			return n, nil
		})
		_, err := streamDrain(t, seq)
		check.Nil(t, err)
		if got := highest.Load(); got != 3 {
			t.Fatalf("at most %d calls ran at once, want 3", got)
		}
	})
}

func TestStreamBoundsUnreadResults(t *testing.T) {
	check.Bubble(t, "a slow reader slows the input down", func(t *testing.T) {
		const limit = 4
		var pulled, running, highest atomic.Int64
		seq := tick.Stream(context.Background(), limit, "work", streamEndless(&pulled), func(_ context.Context, n int) (int, error) {
			now := running.Add(1)
			for old := highest.Load(); now > old && !highest.CompareAndSwap(old, now); old = highest.Load() {
			}
			running.Add(-1)
			return n, nil
		})
		read := 0
		for v, err := range seq {
			check.Nil(t, err)
			if v != read {
				t.Fatalf("got %d, want %d", v, read)
			}
			read++
			synctest.Wait() // the producer has taken all the room that there is
			if got, want := pulled.Load(), int64(read+limit); got != want {
				t.Fatalf("after %d results items gave %d items, want %d", read, got, want)
			}
			if read == 50 {
				break
			}
		}
		if highest.Load() > limit {
			t.Fatalf("%d calls ran at once, want at most %d", highest.Load(), limit)
		}
	})
}

func TestStreamYieldsReadyResultWhileItemsBlocks(t *testing.T) {
	check.Bubble(t, "ready result", func(t *testing.T) {
		release := make(chan struct{})
		items := func(yield func(int) bool) {
			if !yield(7) {
				return
			}
			<-release // the next item is not ready
		}
		var got []int
		for v, err := range tick.Stream(context.Background(), 2, "double", items, streamDouble) {
			check.Nil(t, err)
			got = append(got, v)
			if len(got) == 1 {
				close(release) // only now may items end
			}
		}
		streamWant(t, got, []int{14})
	})
}

func TestStreamStartsWhenRangeBegins(t *testing.T) {
	check.Bubble(t, "lazy and repeatable", func(t *testing.T) {
		var pulls, calls atomic.Int64
		items := func(yield func(int) bool) {
			pulls.Add(1)
			for i := range 3 {
				if !yield(i) {
					return
				}
			}
		}
		seq := tick.Stream(context.Background(), 2, "count", items, func(_ context.Context, n int) (int, error) {
			calls.Add(1)
			return n, nil
		})
		synctest.Wait()
		if pulls.Load() != 0 || calls.Load() != 0 {
			t.Fatalf("started before the range: %d pulls, %d calls", pulls.Load(), calls.Load())
		}
		for range 2 {
			got, err := streamDrain(t, seq)
			check.Nil(t, err)
			streamWant(t, got, []int{0, 1, 2})
		}
		if pulls.Load() != 2 || calls.Load() != 6 {
			t.Fatalf("%d pulls and %d calls after two ranges, want 2 and 6", pulls.Load(), calls.Load())
		}
	})
}

func TestStreamFailureEndsTheStream(t *testing.T) {
	check.Bubble(t, "results before it, then the error", func(t *testing.T) {
		seq := tick.Stream(context.Background(), 4, "double", streamInts(8), func(_ context.Context, n int) (int, error) {
			if n == 3 {
				return 99, check.ErrBoom
			}
			return n * 2, nil
		})
		got, err := streamDrain(t, seq)
		check.Is(t, err, check.ErrBoom)
		streamWant(t, got, []int{0, 2, 4})
	})
	check.Bubble(t, "items after it are not started", func(t *testing.T) {
		var pulled, calls atomic.Int64
		seq := tick.Stream(context.Background(), 2, "work", streamEndless(&pulled), func(_ context.Context, n int) (int, error) {
			calls.Add(1)
			if n == 5 {
				return 0, check.ErrBoom
			}
			return n, nil
		})
		_, err := streamDrain(t, seq)
		check.Is(t, err, check.ErrBoom)
		if calls.Load() > 5+2+1 {
			t.Fatalf("%d calls, but the failure is item 5 and the limit is 2", calls.Load())
		}
	})
}

func TestStreamStopsTakingItemsAfterAFailure(t *testing.T) {
	check.Bubble(t, "even when room appears", func(t *testing.T) {
		const limit = 4
		var pulled atomic.Int64
		seq := tick.Stream(context.Background(), limit, "work", streamEndless(&pulled), func(_ context.Context, n int) (int, error) {
			switch n {
			case 0:
				time.Sleep(100 * time.Millisecond)
			case 1:
				time.Sleep(10 * time.Millisecond) // the ring is full by now
				return 0, check.ErrBoom
			}
			return n, nil
		})
		for _, err := range seq {
			check.Nil(t, err) // item 0
			synctest.Wait()   // its place is free, and item 1 has failed
			if pulled.Load() != limit {
				t.Fatalf("items gave %d items, want %d", pulled.Load(), limit)
			}
			break
		}
	})
}

func TestStreamLaterFailureWaitsForEarlierItems(t *testing.T) {
	check.Bubble(t, "the earlier item succeeds", func(t *testing.T) {
		var canceled atomic.Bool
		seq := tick.Stream(context.Background(), 3, "work", streamInts(3), func(ctx context.Context, n int) (int, error) {
			switch n {
			case 0:
				time.Sleep(100 * time.Millisecond)
				canceled.Store(ctx.Err() != nil)
				return 10, nil
			case 1:
				return 0, check.ErrBoom
			}
			return n, nil
		})
		got, err := streamDrain(t, seq)
		check.Is(t, err, check.ErrBoom)
		streamWant(t, got, []int{10})
		if canceled.Load() {
			t.Fatal("a later failure canceled an earlier call")
		}
	})
	check.Bubble(t, "the earlier item fails too", func(t *testing.T) {
		errFirst := errors.New("first in order")
		seq := tick.Stream(context.Background(), 3, "work", streamInts(3), func(_ context.Context, n int) (int, error) {
			if n == 0 {
				time.Sleep(100 * time.Millisecond)
				return 0, errFirst
			}
			return 0, check.ErrBoom // sooner in time
		})
		got, err := streamDrain(t, seq)
		check.Is(t, err, errFirst)
		check.NotIs(t, err, check.ErrBoom)
		streamWant(t, got, nil)
	})
}

func TestStreamPanicInCall(t *testing.T) {
	check.Bubble(t, "cancels at once and follows the results before it", func(t *testing.T) {
		start := time.Now()
		var sawCancel time.Duration
		seq := tick.Stream(context.Background(), 3, "p", streamInts(3), func(ctx context.Context, n int) (int, error) {
			switch n {
			case 0:
				return 5, nil
			case 1:
				time.Sleep(10 * time.Millisecond)
				panic("bad")
			}
			<-ctx.Done()
			sawCancel = time.Since(start)
			return 0, ctx.Err()
		})
		got, err := streamDrain(t, seq)
		stack := check.PanicError(t, err, "p[1]", "bad")
		if stack == "" {
			t.Fatal("no stack")
		}
		streamWant(t, got, []int{5})
		if sawCancel != 10*time.Millisecond {
			t.Fatalf("the sibling saw the cancel after %v, want 10ms", sawCancel)
		}
	})
	check.Bubble(t, "stands in for an earlier call that it cut short", func(t *testing.T) {
		seq := tick.Stream(context.Background(), 3, "p", streamInts(3), func(ctx context.Context, n int) (int, error) {
			if n == 2 {
				panic("bad")
			}
			<-ctx.Done()
			return 0, ctx.Err()
		})
		got, err := streamDrain(t, seq)
		check.PanicError(t, err, "p[2]", "bad")
		check.NotIs(t, err, context.Canceled)
		streamWant(t, got, nil)
	})
	check.Bubble(t, "is not reported twice", func(t *testing.T) {
		var r check.Reports
		ctx := tick.WithHook(context.Background(), r.Hook())
		_, err := streamDrain(t, tick.Stream(ctx, 1, "p", streamInts(1), func(context.Context, int) (int, error) { panic("bad") }))
		check.PanicError(t, err, "p[0]", "bad")
		if r.Count() != 0 {
			t.Fatalf("%d reports for a panic that the reader got, want 0", r.Count())
		}
	})
}

func TestStreamPanicInItems(t *testing.T) {
	check.Bubble(t, "follows the results before it", func(t *testing.T) {
		items := func(yield func(int) bool) {
			yield(1)
			yield(2)
			time.Sleep(time.Millisecond) // the calls are done
			panic("bad items")
		}
		got, err := streamDrain(t, tick.Stream(context.Background(), 4, "p", items, streamDouble))
		check.PanicError(t, err, "p[2]", "bad items")
		streamWant(t, got, []int{2, 4})
	})
	check.Bubble(t, "cancels the calls at once", func(t *testing.T) {
		items := func(yield func(int) bool) {
			yield(1)
			time.Sleep(10 * time.Millisecond)
			panic("bad items")
		}
		start := time.Now()
		var sawCancel time.Duration
		seq := tick.Stream(context.Background(), 4, "p", items, func(ctx context.Context, n int) (int, error) {
			<-ctx.Done()
			sawCancel = time.Since(start)
			return 0, ctx.Err()
		})
		got, err := streamDrain(t, seq)
		check.PanicError(t, err, "p[1]", "bad items")
		streamWant(t, got, nil)
		if sawCancel != 10*time.Millisecond {
			t.Fatalf("the call saw the cancel after %v, want 10ms", sawCancel)
		}
	})
}

func TestStreamGoexit(t *testing.T) {
	check.Bubble(t, "in a call", func(t *testing.T) {
		seq := tick.Stream(context.Background(), 2, "g", streamInts(6), func(_ context.Context, n int) (int, error) {
			if n == 1 {
				runtime.Goexit()
			}
			return n, nil
		})
		got, err := streamDrain(t, seq)
		check.Is(t, err, tick.ErrGoexit)
		streamWant(t, got, []int{0})
	})
	check.Bubble(t, "in a call, with limit 1", func(t *testing.T) {
		seq := tick.Stream(context.Background(), 1, "g", streamInts(6), func(_ context.Context, n int) (int, error) {
			if n == 0 {
				runtime.Goexit()
			}
			return n, nil
		})
		_, err := streamDrain(t, seq)
		check.Is(t, err, tick.ErrGoexit)
	})
	check.Bubble(t, "in items", func(t *testing.T) {
		items := func(yield func(int) bool) {
			yield(1)
			runtime.Goexit()
		}
		got, err := streamDrain(t, tick.Stream(context.Background(), 2, "g", items, streamDouble))
		check.Is(t, err, tick.ErrGoexit)
		streamWant(t, got, []int{2})
	})
}

func TestStreamLeavingTheLoop(t *testing.T) {
	// slow is a call that ends only with its context, and then takes a while.
	slow := func(running *atomic.Int64) func(context.Context, int) (int, error) {
		return func(ctx context.Context, n int) (int, error) {
			if n == 0 {
				return 0, nil
			}
			running.Add(1)
			defer running.Add(-1)
			<-ctx.Done()
			time.Sleep(time.Second)
			return 0, ctx.Err()
		}
	}
	check.Bubble(t, "break cancels the calls and waits for them", func(t *testing.T) {
		var running, pulled atomic.Int64
		start := time.Now()
		for _, err := range tick.Stream(context.Background(), 4, "work", streamEndless(&pulled), slow(&running)) {
			check.Nil(t, err)
			synctest.Wait()
			break
		}
		if running.Load() != 0 {
			t.Fatalf("%d calls still run after the loop", running.Load())
		}
		check.Elapsed(t, start, time.Second)
	})
	check.Bubble(t, "a panic in the body", func(t *testing.T) {
		var running, pulled atomic.Int64
		func() {
			defer func() {
				if recover() != "body" {
					t.Error("the panic of the body did not pass through")
				}
			}()
			for _, err := range tick.Stream(context.Background(), 4, "work", streamEndless(&pulled), slow(&running)) {
				check.Nil(t, err)
				synctest.Wait()
				panic("body")
			}
		}()
		if running.Load() != 0 {
			t.Fatalf("%d calls still run after the loop", running.Load())
		}
	})
	check.Bubble(t, "Goexit in the body", func(t *testing.T) {
		var running, pulled atomic.Int64
		done := make(chan struct{})
		go func() {
			defer close(done)
			for _, err := range tick.Stream(context.Background(), 4, "work", streamEndless(&pulled), slow(&running)) {
				check.Nil(t, err)
				synctest.Wait()
				runtime.Goexit()
			}
		}()
		<-done
		if running.Load() != 0 {
			t.Fatalf("%d calls still run after the loop", running.Load())
		}
	})
	check.Bubble(t, "waits for items when it is blocked", func(t *testing.T) {
		release := make(chan struct{})
		items := func(yield func(int) bool) {
			if !yield(1) {
				return
			}
			<-release
		}
		left := make(chan struct{})
		go func() {
			defer close(left)
			for _, err := range tick.Stream(context.Background(), 2, "work", items, streamDouble) {
				check.Nil(t, err)
				break
			}
		}()
		synctest.Wait()
		select {
		case <-left:
			t.Fatal("the range returned while items was blocked")
		default:
		}
		close(release)
		synctest.Wait()
		select {
		case <-left:
		default:
			t.Fatal("the range did not return after items did")
		}
	})
}

func TestStreamReportsPanicsThatNobodySees(t *testing.T) {
	check.Bubble(t, "after break", func(t *testing.T) {
		var r check.Reports
		ctx := tick.WithHook(context.Background(), r.Hook())
		seq := tick.Stream(ctx, 3, "p", streamInts(3), func(_ context.Context, n int) (int, error) {
			if n == 1 {
				time.Sleep(time.Millisecond) // item 0 has started
				panic("late")
			}
			return n, nil
		})
		for _, err := range seq {
			check.Nil(t, err)
			time.Sleep(time.Second) // the panic has happened
			break
		}
		if r.Count() != 1 {
			t.Fatalf("%d reports, want 1: %v", r.Count(), r.Panics())
		}
		check.PanicError(t, r.Panics()[0], "p[1]", "late")
	})
	check.Bubble(t, "behind an earlier failure", func(t *testing.T) {
		var r check.Reports
		ctx := tick.WithHook(context.Background(), r.Hook())
		seq := tick.Stream(ctx, 3, "p", streamInts(3), func(_ context.Context, n int) (int, error) {
			if n == 0 {
				time.Sleep(10 * time.Millisecond) // ignores the cancel of the panic
				return 0, check.ErrBoom
			}
			time.Sleep(time.Millisecond) // item 0 has started
			panic("late")
		})
		_, err := streamDrain(t, seq)
		check.Is(t, err, check.ErrBoom)
		if r.Count() != 2 {
			t.Fatalf("%d reports, want 2", r.Count())
		}
	})
	check.Bubble(t, "without a hook, to the log", func(t *testing.T) {
		l := check.CaptureLogs(t)
		seq := tick.Stream(context.Background(), 2, "p", streamInts(2), func(_ context.Context, n int) (int, error) {
			if n == 1 {
				time.Sleep(time.Millisecond) // item 0 has started
				panic("late")
			}
			return n, nil
		})
		for _, err := range seq {
			check.Nil(t, err)
			time.Sleep(time.Second)
			break
		}
		if l.Count() != 1 {
			t.Fatalf("%d log messages, want 1", l.Count())
		}
	})
}

func TestStreamContextEnds(t *testing.T) {
	check.Bubble(t, "cuts work short", func(t *testing.T) {
		cause := errors.New("shutting down")
		ctx, cancel := context.WithCancelCause(context.Background())
		time.AfterFunc(10*time.Millisecond, func() { cancel(cause) })
		var pulled atomic.Int64
		got, err := streamDrain(t, tick.Stream(ctx, 2, "work", streamEndless(&pulled), func(ctx context.Context, n int) (int, error) {
			<-ctx.Done()
			return n, ctx.Err()
		}))
		check.Is(t, err, context.Canceled)
		check.Is(t, err, cause)
		streamWant(t, got, nil)
	})
	check.Bubble(t, "does not start the next item", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		var calls atomic.Int64
		_, err := streamDrain(t, tick.Stream(ctx, 2, "work", streamInts(3), func(_ context.Context, n int) (int, error) {
			calls.Add(1)
			return n, nil
		}))
		check.Is(t, err, context.Canceled)
		check.Is(t, err, tick.ErrNotStarted)
		if calls.Load() != 0 {
			t.Fatalf("%d calls ran after the cancel", calls.Load())
		}
	})
	check.Bubble(t, "without items there is nothing to cut", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		got, err := streamDrain(t, tick.Stream(ctx, 2, "work", streamInts(0), streamDouble))
		check.Nil(t, err)
		streamWant(t, got, nil)
	})
	check.Bubble(t, "complete work is not an error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var got []int
		for v, err := range tick.Stream(ctx, 4, "work", streamInts(3), streamDouble) {
			check.Nil(t, err)
			if got = append(got, v); len(got) == 1 {
				synctest.Wait() // everything is done
				cancel()
			}
		}
		streamWant(t, got, []int{0, 2, 4})
	})
	check.Bubble(t, "an endless stream ends with the error after its results", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var pulled atomic.Int64
		var got []int
		var failure error
		for v, err := range tick.Stream(ctx, 1, "work", streamEndless(&pulled), streamDouble) {
			if err != nil {
				failure = err
				continue
			}
			got = append(got, v)
			if len(got) == 1 {
				synctest.Wait()
				cancel()
				synctest.Wait() // the producer has met the cancel while it waited for room
			}
		}
		check.Is(t, failure, context.Canceled)
		check.Is(t, failure, tick.ErrNotStarted)
		if len(got) < 1 || len(got) > 2 {
			t.Fatalf("got %d results, want 1 or 2", len(got))
		}
	})
}

func TestStreamHook(t *testing.T) {
	check.Bubble(t, "sees each item under the name", func(t *testing.T) {
		var mu sync.Mutex
		var started, ended []string
		hook := &tick.Hook{
			TaskStart: func(ctx context.Context, task tick.TaskInfo) context.Context {
				mu.Lock()
				defer mu.Unlock()
				started = append(started, task.Name)
				return ctx
			},
			TaskEnd: func(_ context.Context, task tick.TaskInfo, _ error) {
				mu.Lock()
				defer mu.Unlock()
				ended = append(ended, task.Name)
			},
		}
		ctx := tick.WithHook(context.Background(), hook)
		_, err := streamDrain(t, tick.Stream(ctx, 2, "double", streamInts(5), streamDouble))
		check.Nil(t, err)
		want := []string{"double", "double", "double", "double", "double"}
		streamWant(t, started, want)
		streamWant(t, ended, want)
	})
}

func TestStreamLimitBelowOnePanicsAtTheCall(t *testing.T) {
	for _, limit := range []tick.Limit{0, -1} {
		check.Panics(t, func() { tick.Stream(context.Background(), limit, "x", streamInts(1), streamDouble) })
	}
}

// TestStreamRace mixes success, failure, panic, Goexit and cancel, with
// readers that stop at random.
func TestStreamRace(t *testing.T) {
	for seed := range 40 {
		check.Bubble(t, fmt.Sprint("seed ", seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(uint64(seed), 1))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var r check.Reports
			ctx = tick.WithHook(ctx, r.Hook())
			kinds := make([]int, 64)
			sleeps := make([]time.Duration, len(kinds))
			for i := range kinds {
				kinds[i] = rng.IntN(12) // 0 fails, 1 panics, 2 Goexit, the rest succeed
				sleeps[i] = time.Duration(rng.IntN(3)) * time.Millisecond
			}
			stopAt, cancelAt := rng.IntN(80), rng.IntN(80)
			limit := tick.Limit(1 + rng.IntN(5))
			var running atomic.Int64
			f := func(ctx context.Context, n int) (int, error) {
				if running.Add(1) > int64(limit) {
					t.Error("over the limit")
				}
				defer running.Add(-1)
				time.Sleep(sleeps[n])
				switch kinds[n] {
				case 0:
					return 0, check.ErrBoom
				case 1:
					panic(n)
				case 2:
					runtime.Goexit()
				}
				return n, nil
			}
			next := 0
			for v, err := range tick.Stream(ctx, limit, "race", streamInts(len(kinds)), f) {
				if err != nil {
					if _, ok := errors.AsType[*tick.PanicError](err); !ok &&
						!errors.Is(err, check.ErrBoom) && !errors.Is(err, tick.ErrGoexit) && !errors.Is(err, context.Canceled) {
						t.Errorf("unexpected error %v", err)
					}
					break
				}
				if v != next {
					t.Fatalf("got %d, want %d", v, next)
				}
				next++
				if next == cancelAt {
					cancel()
				}
				if next == stopAt {
					break
				}
			}
			if running.Load() != 0 {
				t.Fatalf("%d calls run after the loop", running.Load())
			}
		})
	}
}

// streamSpin is a call that works for about a microsecond.
func streamSpin(_ context.Context, n int) (int, error) {
	for range 400 {
		n = n*31 + 7
	}
	return n, nil
}

// BenchmarkStream measures 1000 items for each op, so divide by 1000 for one
// item. "idle" calls do no work, which is the worst case: every item then costs
// a hand-over between goroutines. "spin" calls work for about a microsecond.
func BenchmarkStream(b *testing.B) {
	calls := map[string]func(context.Context, int) (int, error){"idle": streamDouble, "spin": streamSpin}
	for _, kind := range []string{"idle", "spin"} {
		for _, limit := range []tick.Limit{1, 4, tick.Limit(runtime.GOMAXPROCS(0))} {
			b.Run(fmt.Sprintf("%s/limit=%d", kind, limit), func(b *testing.B) {
				b.ReportAllocs()
				ctx := context.Background()
				for b.Loop() {
					for _, err := range tick.Stream(ctx, limit, "bench", streamInts(1000), calls[kind]) {
						if err != nil {
							b.Fatal(err)
						}
					}
				}
			})
		}
	}
}

func TestStreamStartsNothingAfterFailure(t *testing.T) {
	check.Bubble(t, "even if items was waiting", func(t *testing.T) {
		var calls atomic.Int64
		items := func(yield func(int) bool) {
			if yield(0) {
				time.Sleep(time.Second) // item 0 fails meanwhile
				yield(1)
			}
		}
		slow := func(_ context.Context, _ int) (int, error) { calls.Add(1); return 0, check.ErrBoom }
		for _, err := range tick.Stream(t.Context(), 3, "s", iter.Seq[int](items), slow) {
			check.Is(t, err, check.ErrBoom)
			time.Sleep(time.Minute) // keep the stream open
		}
		if calls.Load() != 1 {
			t.Fatalf("%d calls, want 1", calls.Load())
		}
	})
}

func TestStreamAfterTheReaderLeft(t *testing.T) {
	check.Bubble(t, "takes no further item", func(t *testing.T) {
		taken := 0
		items := func(yield func(int) bool) {
			for yield(taken) {
				taken++
			}
		}
		for _, err := range tick.Stream(t.Context(), 1, "s", items, func(_ context.Context, n int) (int, error) { return n, nil }) {
			check.Nil(t, err)
			synctest.Wait() // item 1 has taken the only place
			break
		}
		if taken != 1 {
			t.Fatalf("items gave %d more after item 1", taken-1)
		}
	})
	check.Bubble(t, "does not report a panic that canceled the context", func(t *testing.T) {
		var panics atomic.Int64
		base := tick.WithHook(t.Context(), &tick.Hook{Panicked: func(context.Context, *tick.PanicError) { panics.Add(1) }})
		ctx, cancel := context.WithCancelCause(base)
		defer cancel(nil)
		_, bug := tick.Run(t.Context(), 1, func(*tick.Group) (int, error) { panic("elsewhere") })
		f := func(ctx context.Context, n int) (int, error) {
			if n == 0 {
				return 0, nil
			}
			<-ctx.Done()
			return 0, context.Cause(ctx)
		}
		for _, err := range tick.Stream(ctx, 2, "s", slices.Values([]int{0, 1, 2}), f) {
			check.Nil(t, err)
			synctest.Wait()
			cancel(bug)
			break
		}
		if panics.Load() != 0 {
			t.Fatalf("%d reports, want none", panics.Load())
		}
	})
}

func ExampleStream() {
	words := func(yield func(string) bool) {
		for _, w := range []string{"one", "three", "seven"} {
			if !yield(w) {
				return
			}
		}
	}
	length := func(_ context.Context, w string) (int, error) { return len(w), nil }

	for n, err := range tick.Stream(context.Background(), 2, "length", words, length) {
		if err != nil {
			fmt.Println("failed:", err)
			break
		}
		fmt.Println(n)
	}
	// Output:
	// 3
	// 5
	// 5
}
