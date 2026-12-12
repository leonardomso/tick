package stream_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"math"
	"math/rand/v2"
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

// tasksOf is a function for StreamTasks that starts n tasks with f.
func tasksOf(n int, f func(context.Context, int) (int, error)) func(context.Context, *tick.Pusher[int]) error {
	return func(_ context.Context, s *tick.Pusher[int]) error {
		for i := range n {
			s.Go(fmt.Sprint("task ", i), func(ctx context.Context) (int, error) { return f(ctx, i) })
		}
		return nil
	}
}

func TestStreamTasks(t *testing.T) {
	for _, limit := range streamLimits(10) {
		check.Bubble(t, fmt.Sprint("in the order of Go, limit ", limit), func(t *testing.T) {
			var g streamGuard
			got, err := streamDrain(t, tick.StreamTasks(t.Context(), limit, tasksOf(10, g.wrap(func(_ context.Context, n int) (int, error) {
				time.Sleep(time.Duration(10-n) * time.Second) // the later ones finish first
				return n, nil
			}))))
			check.Nil(t, err)
			streamWant(t, got, slices.Collect(streamInts(10)))
			g.idle(t)
		})
	}
	check.Bubble(t, "no tasks, and a range for each call of f", func(t *testing.T) {
		calls := 0
		seq := tick.StreamTasks(t.Context(), 1, func(context.Context, *tick.Pusher[int]) error { calls++; return nil })
		if calls != 0 {
			t.Error("f ran before the range")
		}
		for range 2 {
			got, err := streamDrain(t, seq)
			check.Nil(t, err)
			streamWant(t, got, nil)
		}
		if calls != 2 {
			t.Errorf("f ran %d times, want 2", calls)
		}
		check.Panics(t, func() { tick.StreamTasks(t.Context(), 0, tasksOf(0, nil)) })
	})
	check.Bubble(t, "Go waits while limit results are unread", func(t *testing.T) {
		var started atomic.Int64
		read := 0
		for n, err := range tick.StreamTasks(t.Context(), 3, func(_ context.Context, s *tick.Pusher[int]) error {
			for i := range 20 {
				s.Go("t", func(context.Context) (int, error) { return i, nil })
				started.Add(1)
			}
			return nil
		}) {
			check.Nil(t, err)
			if n != read {
				t.Fatalf("got %d, want %d", n, read)
			}
			read++
			synctest.Wait()
			if want := int64(min(read+3, 20)); started.Load() != want {
				t.Fatalf("after %d results %d tasks had started, want %d", read, started.Load(), want)
			}
		}
	})
	check.Bubble(t, "a ready result comes while f blocks", func(t *testing.T) {
		start := time.Now()
		for _, err := range tick.StreamTasks(t.Context(), 2, func(_ context.Context, s *tick.Pusher[int]) error {
			s.Go("t", check.Value(1))
			time.Sleep(time.Hour)
			return nil
		}) {
			check.Nil(t, err)
			check.Elapsed(t, start, 0)
		}
		check.Elapsed(t, start, time.Hour)
	})
	check.Bubble(t, "the hook sees the name of each task", func(t *testing.T) {
		var mu sync.Mutex
		var names []string
		hook := &tick.Hook{TaskEnd: func(_ context.Context, task tick.TaskInfo, _ error) {
			mu.Lock()
			defer mu.Unlock()
			names = append(names, task.Name)
		}}
		_, err := streamDrain(t, tick.StreamTasks(tick.WithHook(t.Context(), hook), 1, tasksOf(3, streamDouble)))
		check.Nil(t, err)
		streamWant(t, names, []string{"task 0", "task 1", "task 2"})
	})
}

func TestStreamTasksFailure(t *testing.T) {
	check.Bubble(t, "of a task ends f, but not an earlier task", func(t *testing.T) {
		start := time.Now()
		var cause error
		got, err := streamDrain(t, tick.StreamTasks(t.Context(), 4, func(ctx context.Context, s *tick.Pusher[int]) error {
			s.Go("slow", func(ctx context.Context) (int, error) { time.Sleep(time.Minute); return 1, ctx.Err() })
			s.Go("bad", func(context.Context) (int, error) { time.Sleep(time.Second); return 0, check.ErrBoom })
			<-ctx.Done()
			check.Elapsed(t, start, time.Second)
			cause = context.Cause(ctx)
			s.Go("late", func(context.Context) (int, error) { t.Error("ran"); return 0, nil })
			return ctx.Err()
		}))
		streamWant(t, got, []int{1})
		if err != check.ErrBoom {
			t.Errorf("got %v, want %v", err, check.ErrBoom)
		}
		check.Is(t, cause, check.ErrBoom)
		check.Elapsed(t, start, time.Minute)
	})
	check.Bubble(t, "of a task releases a Go that waits for room", func(t *testing.T) {
		start := time.Now()
		_, err := streamDrain(t, tick.StreamTasks(t.Context(), 2, func(_ context.Context, s *tick.Pusher[int]) error {
			s.Go("slow", check.After(time.Minute))
			s.Go("bad", func(context.Context) (int, error) { time.Sleep(time.Second); return 0, check.ErrBoom })
			s.Go("late", func(context.Context) (int, error) { t.Error("ran"); return 0, nil })
			check.Elapsed(t, start, time.Second)
			return nil
		}))
		check.Is(t, err, check.ErrBoom)
	})
	check.Bubble(t, "of f comes after the results", func(t *testing.T) {
		for _, want := range []error{check.ErrBoom, context.Canceled} { // the second one only looks like a cancel
			got, err := streamDrain(t, tick.StreamTasks(t.Context(), 4, func(_ context.Context, s *tick.Pusher[int]) error {
				s.Go("a", check.After(time.Second))
				s.Go("b", check.After(time.Minute))
				return want
			}))
			streamWant(t, got, []int{1, 1})
			if err != want {
				t.Errorf("got %v, want %v", err, want)
			}
		}
	})
	check.Bubble(t, "of f that looks like a cancel, before a real one", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		own := fmt.Errorf("the server hung up: %w", context.Canceled)
		got, err := streamDrain(t, tick.StreamTasks(ctx, 2, func(_ context.Context, s *tick.Pusher[int]) error {
			s.Go("a", func(context.Context) (int, error) { time.Sleep(time.Second); cancel(check.ErrBoom); return 1, nil })
			return own
		}))
		streamWant(t, got, []int{1})
		check.Is(t, err, own)
		check.NotIs(t, err, check.ErrBoom)
	})
	check.Bubble(t, "a panic of a task cancels the others", func(t *testing.T) {
		var r check.Reports
		start := time.Now()
		_, err := streamDrain(t, tick.StreamTasks(tick.WithHook(t.Context(), r.Hook()), 3, func(ctx context.Context, s *tick.Pusher[int]) error {
			s.Go("cut", check.UntilCanceled)
			s.Go("bad", check.Panicking("p"))
			<-ctx.Done()
			return context.Cause(ctx) // the same panic again
		}))
		check.PanicError(t, err, "bad", "p")
		streamUnseen(t, &r)
		check.Elapsed(t, start, 0)
	})
	check.Bubble(t, "a panic of f cancels the tasks", func(t *testing.T) {
		start := time.Now()
		_, err := streamDrain(t, tick.StreamTasks(t.Context(), 3, func(_ context.Context, s *tick.Pusher[int]) error {
			s.Go("cut", check.UntilCanceled)
			panic("f")
		}))
		check.PanicError(t, err, "StreamTasks", "f")
		check.Elapsed(t, start, 0)
	})
	check.Bubble(t, "Goexit in f, and in a task", func(t *testing.T) {
		got, err := streamDrain(t, tick.StreamTasks(t.Context(), 3, func(_ context.Context, s *tick.Pusher[int]) error {
			s.Go("a", check.After(time.Second))
			runtime.Goexit()
			return nil
		}))
		streamWant(t, got, []int{1})
		check.Is(t, err, tick.ErrGoexit)
		_, err = streamDrain(t, tick.StreamTasks(t.Context(), 1, tasksOf(3, func(context.Context, int) (int, error) { runtime.Goexit(); return 0, nil })))
		check.Is(t, err, tick.ErrGoexit)
	})
	check.Bubble(t, "nil functions", func(t *testing.T) {
		_, err := streamDrain(t, tick.StreamTasks[int](t.Context(), 1, nil))
		if p, ok := errors.AsType[*tick.PanicError](err); !ok || p.Task != "StreamTasks" {
			t.Fatalf("got %v, want the panic of StreamTasks", err)
		}
		_, err = streamDrain(t, tick.StreamTasks(t.Context(), 1, func(_ context.Context, s *tick.Pusher[int]) error { s.Go("nil", nil); return nil }))
		if p, ok := errors.AsType[*tick.PanicError](err); !ok || p.Task != "nil" {
			t.Fatalf("got %v, want the panic of nil", err)
		}
	})
}

func TestStreamTasksEnds(t *testing.T) {
	stop := errors.New("stop")
	check.Bubble(t, "when the reader leaves", func(t *testing.T) {
		var r check.Reports
		var g streamGuard
		ended := false
		for n, err := range tick.StreamTasks(tick.WithHook(t.Context(), r.Hook()), 2, func(ctx context.Context, s *tick.Pusher[int]) error {
			for i := 0; ctx.Err() == nil; i++ {
				s.Go("t", func(ctx context.Context) (int, error) {
					return g.wrap(func(ctx context.Context, n int) (int, error) {
						if n == 0 {
							return n, nil
						}
						_, _ = check.UntilCanceled(ctx)
						panic(n)
					})(ctx, i)
				})
			}
			time.Sleep(time.Second) // the range waits for f
			ended = true
			return nil
		}) {
			check.Nil(t, err)
			if n != 0 {
				t.Fatalf("got %d", n)
			}
			synctest.Wait()
			break
		}
		if !ended {
			t.Error("the range did not wait for f")
		}
		g.idle(t)
		streamUnseen(t, &r, "t", "t")
	})
	check.Bubble(t, "when ctx does, and cuts work", func(t *testing.T) {
		for _, limit := range []tick.Limit{1, 2, 8} {
			ctx, cancel := context.WithCancelCause(t.Context())
			time.AfterFunc(time.Second, func() { cancel(stop) })
			wait := func(ctx context.Context, _ int) (int, error) { return check.UntilCanceled(ctx) }
			_, err := streamDrain(t, tick.StreamTasks(ctx, limit, tasksOf(5, wait)))
			check.Is(t, err, context.Canceled)
			check.Is(t, err, stop)
			check.NotIs(t, err, tick.ErrNotStarted)
		}
	})
	check.Bubble(t, "a task that Go did not start is an error", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(stop)
		_, err := streamDrain(t, tick.StreamTasks(ctx, 1, tasksOf(2, streamDouble)))
		check.Is(t, err, tick.ErrNotStarted)
		check.Is(t, err, stop)
	})
	check.Bubble(t, "a cancel that cut nothing is no error", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		got, err := streamDrain(t, tick.StreamTasks(ctx, 3, func(_ context.Context, s *tick.Pusher[int]) error {
			s.Go("t", check.Value(1))
			synctest.Wait()
			cancel(stop)
			return nil
		}))
		check.Nil(t, err)
		streamWant(t, got, []int{1})
	})
	check.Bubble(t, "f returns the error of its context", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		time.AfterFunc(time.Second, func() { cancel(stop) })
		_, err := streamDrain(t, tick.StreamTasks(ctx, 3, func(ctx context.Context, _ *tick.Pusher[int]) error { <-ctx.Done(); return ctx.Err() }))
		check.Is(t, err, context.Canceled)
		check.Is(t, err, stop)
	})
}

func TestPusher(t *testing.T) {
	check.Bubble(t, "Go from several goroutines", func(t *testing.T) {
		const producers, each = 5, 40
		var g streamGuard
		got, err := streamDrain(t, tick.StreamTasks(t.Context(), 3, func(_ context.Context, s *tick.Pusher[int]) error {
			var wg sync.WaitGroup
			for p := range producers {
				wg.Go(func() {
					for i := range each {
						s.Go("t", func(ctx context.Context) (int, error) { return g.wrap(streamIdentity)(ctx, p*each+i) })
					}
				})
			}
			wg.Wait()
			return nil
		}))
		check.Nil(t, err)
		last := map[int]int{}
		for _, n := range got { // the tasks of one goroutine keep their order
			if p := n / each; n%each != last[p] {
				t.Fatalf("got task %d of goroutine %d, want %d", n%each, p, last[p])
			}
			last[n/each]++
		}
		if len(got) != producers*each {
			t.Fatalf("got %d results, want %d", len(got), producers*each)
		}
		g.idle(t)
	})
	check.Bubble(t, "a Go that waits when f returns still counts", func(t *testing.T) {
		got, err := streamDrain(t, tick.StreamTasks(t.Context(), 1, func(_ context.Context, s *tick.Pusher[int]) error {
			s.Go("first", check.After(time.Minute))
			go s.Go("second", check.Value(2))
			time.Sleep(time.Second)
			return nil
		}))
		check.Nil(t, err)
		streamWant(t, got, []int{1, 2})
	})
	check.Bubble(t, "Go in a task", func(t *testing.T) {
		got, err := streamDrain(t, tick.StreamTasks(t.Context(), 3, func(_ context.Context, s *tick.Pusher[int]) error {
			inner := make(chan struct{})
			s.Go("outer", func(context.Context) (int, error) { s.Go("inner", check.Value(2)); close(inner); return 1, nil })
			<-inner
			return nil
		}))
		check.Nil(t, err)
		streamWant(t, got, []int{1, 2})
	})
	check.Bubble(t, "Go after f has returned panics", func(t *testing.T) {
		var kept *tick.Pusher[int]
		seq := tick.StreamTasks(t.Context(), 2, func(_ context.Context, s *tick.Pusher[int]) error {
			kept = s
			s.Go("slow", func(context.Context) (int, error) {
				time.Sleep(time.Second)
				s.Go("too late", check.Value(1))
				return 0, nil
			})
			return nil
		})
		_, err := streamDrain(t, seq)
		if p, ok := errors.AsType[*tick.PanicError](err); !ok || p.Task != "slow" {
			t.Fatalf("got %v, want the panic of slow", err)
		}
		check.Panics(t, func() { kept.Go("after the range", check.Value(1)) })
	})
	check.Bubble(t, "a limit far above the tasks costs no memory", func(t *testing.T) {
		got, err := streamDrain(t, tick.StreamTasks(t.Context(), math.MaxInt, tasksOf(50, streamIdentity)))
		check.Nil(t, err)
		streamWant(t, got, slices.Collect(streamInts(50)))
	})
}

func streamIdentity(_ context.Context, n int) (int, error) { return n, nil }

// FuzzStreamTasks compares StreamTasks with a Stream of the same calls. Both have the
// same failure rules, so a reader must get the same.
func FuzzStreamTasks(f *testing.F) {
	for seed := range uint64(40) {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, seed uint64) {
		rng := rand.New(rand.NewPCG(seed, 3))
		limit, n := tick.Limit(1+rng.IntN(5)), rng.IntN(12)
		kinds, sleeps := make([]int, n), make([]time.Duration, n)
		for i := range n {
			kinds[i], sleeps[i] = rng.IntN(9), time.Duration(1+rng.IntN(1000))*time.Microsecond
		}
		leaveAt, cancelAt := rng.IntN(2*n+2), time.Duration(rng.IntN(6000))*time.Microsecond+1
		call := func(ctx context.Context, i int) (int, error) {
			time.Sleep(sleeps[i])
			switch kinds[i] {
			case 0:
				return 0, check.ErrBoom
			case 1:
				panic("p")
			case 2:
				runtime.Goexit()
			case 3:
				return i, ctx.Err()
			}
			return i, nil
		}
		// run ranges over the result of start, and returns what the reader saw.
		run := func(start func(context.Context) iter.Seq2[int, error]) (seen []string) {
			synctest.Test(t, func(t *testing.T) {
				var r check.Reports
				ctx, cancel := context.WithTimeout(tick.WithHook(t.Context(), r.Hook()), cancelAt)
				defer cancel()
				read := 0
				for v, err := range start(ctx) {
					synctest.Wait() // the next item has started, also if the reader now leaves
					kind := "ok"
					if p, ok := errors.AsType[*tick.PanicError](err); ok {
						kind = fmt.Sprint("panic ", p.Value)
					} else if err != nil {
						kind = fmt.Sprint("error ", errors.Is(err, check.ErrBoom), errors.Is(err, tick.ErrGoexit),
							errors.Is(err, context.DeadlineExceeded), errors.Is(err, tick.ErrNotStarted))
					}
					seen = append(seen, fmt.Sprint(v, " ", kind))
					if read++; read == leaveAt {
						break
					}
				}
				seen = append(seen, fmt.Sprint("panics ", r.Count()))
			})
			return seen
		}
		want := run(func(ctx context.Context) iter.Seq2[int, error] {
			return tick.Stream(ctx, limit, "t", streamInts(n), call)
		})
		got := run(func(ctx context.Context) iter.Seq2[int, error] { return tick.StreamTasks(ctx, limit, tasksOf(n, call)) })
		if !slices.Equal(got, want) {
			t.Errorf("limit %d, kinds %v, sleeps %v, leave %d, cancel %v\nStreamTasks: %q\nStream: %q", limit, kinds, sleeps, leaveAt, cancelAt, got, want)
		}
	})
}
