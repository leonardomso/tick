package tick_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
)

// shareResult is what one caller of Share.Do got.
type shareResult struct {
	val int
	err error
}

// shareDo calls Do in a goroutine of the bubble and sends the result.
func shareDo(s *tick.Share[string, int], ctx context.Context, key string) <-chan shareResult {
	out := make(chan shareResult, 1)
	go func() {
		v, err := s.Do(ctx, key)
		out <- shareResult{v, err}
	}()
	return out
}

func TestShareJoinsCallers(t *testing.T) {
	bubble(t, "one call", func(t *testing.T) {
		var calls atomic.Int32
		s := tick.NewShare("s", func(ctx context.Context, key string) (int, error) {
			calls.Add(1)
			time.Sleep(time.Second)
			return len(key), nil
		})
		var outs []<-chan shareResult
		for range 5 {
			outs = append(outs, shareDo(s, t.Context(), "abc"))
		}
		for _, out := range outs {
			r := <-out
			wantNil(t, r.err)
			if r.val != 3 {
				t.Fatalf("got %d, want 3", r.val)
			}
		}
		if calls.Load() != 1 {
			t.Fatalf("f ran %d times, want 1", calls.Load())
		}
	})

	bubble(t, "not a cache", func(t *testing.T) {
		var calls atomic.Int32
		s := tick.NewShare("s", func(ctx context.Context, key string) (int, error) {
			return int(calls.Add(1)), nil
		})
		for want := 1; want <= 3; want++ {
			v, err := s.Do(t.Context(), "k")
			wantNil(t, err)
			if v != want {
				t.Fatalf("got %d, want %d", v, want)
			}
		}
	})

	bubble(t, "different keys run independently", func(t *testing.T) {
		var started sync.WaitGroup
		started.Add(2)
		release := make(chan struct{})
		s := tick.NewShare("s", func(ctx context.Context, key string) (int, error) {
			started.Done()
			started.Wait() // returns only if both keys run at the same time
			<-release
			return len(key), nil
		})
		a, b := shareDo(s, t.Context(), "a"), shareDo(s, t.Context(), "bb")
		synctest.Wait()
		close(release)
		if r := <-a; r.err != nil || r.val != 1 {
			t.Fatalf("a: %+v", r)
		}
		if r := <-b; r.err != nil || r.val != 2 {
			t.Fatalf("b: %+v", r)
		}
	})

	bubble(t, "error goes to every caller", func(t *testing.T) {
		s := tick.NewShare("s", func(ctx context.Context, key string) (int, error) {
			time.Sleep(time.Second)
			return 0, errBoom
		})
		a, b := shareDo(s, t.Context(), "k"), shareDo(s, t.Context(), "k")
		wantIs(t, (<-a).err, errBoom)
		wantIs(t, (<-b).err, errBoom)
	})
}

func TestShareLeave(t *testing.T) {
	bubble(t, "a leaver goes at once and the call goes on", func(t *testing.T) {
		release := make(chan struct{})
		var canceled atomic.Bool
		s := tick.NewShare("s", func(ctx context.Context, key string) (int, error) {
			select {
			case <-release:
				return 7, nil
			case <-ctx.Done():
				canceled.Store(true)
				return 0, ctx.Err()
			}
		})
		ctxA, cancelA := context.WithCancel(t.Context())
		a, b := shareDo(s, ctxA, "k"), shareDo(s, t.Context(), "k")
		synctest.Wait()
		start := time.Now()
		cancelA()
		r := <-a
		wantElapsed(t, start, 0)
		wantIs(t, r.err, context.Canceled)
		synctest.Wait()
		if canceled.Load() {
			t.Fatal("the call was canceled while another caller waited")
		}
		close(release)
		if r := <-b; r.err != nil || r.val != 7 {
			t.Fatalf("b: %+v", r)
		}
	})

	bubble(t, "the last leaver cancels the call and waits", func(t *testing.T) {
		var cause error
		s := tick.NewShare("s", func(ctx context.Context, key string) (int, error) {
			<-ctx.Done()
			cause = context.Cause(ctx)
			time.Sleep(time.Second)
			return 0, ctx.Err()
		})
		errStop := errors.New("stop")
		ctx, cancel := context.WithCancelCause(t.Context())
		a := shareDo(s, ctx, "k")
		synctest.Wait()
		start := time.Now()
		cancel(errStop)
		r := <-a
		wantElapsed(t, start, time.Second)
		wantIs(t, r.err, context.Canceled)
		wantIs(t, r.err, errStop)
		wantIs(t, cause, errStop)
	})

	bubble(t, "both leave, the second cancels", func(t *testing.T) {
		s := tick.NewShare("s", func(ctx context.Context, key string) (int, error) {
			<-ctx.Done()
			time.Sleep(time.Second)
			return 0, ctx.Err()
		})
		ctxA, cancelA := context.WithCancel(t.Context())
		ctxB, cancelB := context.WithCancel(t.Context())
		a, b := shareDo(s, ctxA, "k"), shareDo(s, ctxB, "k")
		synctest.Wait()
		cancelA()
		wantIs(t, (<-a).err, context.Canceled)
		start := time.Now()
		cancelB()
		wantIs(t, (<-b).err, context.Canceled)
		wantElapsed(t, start, time.Second)
	})

	bubble(t, "a newcomer during the end starts a fresh call", func(t *testing.T) {
		var calls atomic.Int32
		s := tick.NewShare("s", func(ctx context.Context, key string) (int, error) {
			n := int(calls.Add(1))
			if n == 1 {
				<-ctx.Done()
				time.Sleep(time.Second) // slow to end
				return 0, ctx.Err()
			}
			time.Sleep(2 * time.Second)
			return n, ctx.Err()
		})
		ctxA, cancelA := context.WithCancel(t.Context())
		a := shareDo(s, ctxA, "k")
		synctest.Wait()
		cancelA()
		synctest.Wait() // the first call is ending
		b := shareDo(s, t.Context(), "k")
		wantIs(t, (<-a).err, context.Canceled)
		r := <-b
		if r.err != nil || r.val != 2 {
			t.Fatalf("got %+v, want the result of a second call", r)
		}
	})

	bubble(t, "a ready result wins over a ctx that ends", func(t *testing.T) {
		for range 100 {
			release := make(chan struct{})
			s := tick.NewShare("s", func(ctx context.Context, key string) (int, error) {
				<-release
				return 5, nil
			})
			ctx, cancel := context.WithCancel(t.Context())
			a := shareDo(s, ctx, "k")
			synctest.Wait()
			close(release)
			cancel() // before the caller runs again, so both are ready
			synctest.Wait()
			if r := <-a; r.err != nil || r.val != 5 {
				t.Fatalf("got %+v, want the result", r)
			}
		}
	})

	bubble(t, "an ended ctx neither starts nor joins", func(t *testing.T) {
		var calls atomic.Int32
		release := make(chan struct{})
		s := tick.NewShare("s", func(ctx context.Context, key string) (int, error) {
			calls.Add(1)
			select {
			case <-release:
				return 1, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		})
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := s.Do(ctx, "k")
		wantIs(t, err, tick.ErrNotStarted)
		wantIs(t, err, context.Canceled)
		if calls.Load() != 0 {
			t.Fatal("f ran for an ended ctx")
		}

		// It does not join a running call either: a joiner that counted
		// would keep the call alive after the real caller left.
		ctxA, cancelA := context.WithCancel(t.Context())
		a := shareDo(s, ctxA, "k")
		synctest.Wait()
		_, err = s.Do(ctx, "k")
		wantIs(t, err, tick.ErrNotStarted)
		cancelA()
		wantIs(t, (<-a).err, context.Canceled)
	})
}

func TestShareContext(t *testing.T) {
	type key struct{}
	bubble(t, "no values of callers, but the hook", func(t *testing.T) {
		var r reports
		var starts atomic.Int32
		hook := r.hook()
		hook.TaskStart = func(ctx context.Context, info tick.TaskInfo) context.Context {
			starts.Add(1)
			if info.Name != "s" {
				t.Errorf("task name %q", info.Name)
			}
			return ctx
		}
		var seen any
		s := tick.NewShare("s", func(ctx context.Context, k string) (int, error) {
			seen = ctx.Value(key{})
			time.Sleep(time.Second)
			return 1, nil
		})
		ctx := context.WithValue(tick.WithHook(t.Context(), hook), key{}, "v")
		a := shareDo(s, ctx, "k")
		synctest.Wait()
		b := shareDo(s, t.Context(), "k")
		wantNil(t, (<-a).err)
		wantNil(t, (<-b).err)
		if seen != nil {
			t.Fatalf("the call sees the value %v of a caller", seen)
		}
		if starts.Load() != 1 {
			t.Fatalf("hook saw %d starts, want 1", starts.Load())
		}
	})

	bubble(t, "the call has no cancel of its callers while one stays", func(t *testing.T) {
		s := tick.NewShare("s", func(ctx context.Context, k string) (int, error) {
			time.Sleep(time.Second)
			return 1, ctx.Err()
		})
		ctxA, cancelA := context.WithCancel(t.Context())
		a, b := shareDo(s, ctxA, "k"), shareDo(s, t.Context(), "k")
		synctest.Wait()
		cancelA()
		wantIs(t, (<-a).err, context.Canceled)
		wantNil(t, (<-b).err)
	})
}

func TestShareFailures(t *testing.T) {
	bubble(t, "panic reaches every caller and is reported once", func(t *testing.T) {
		var r reports
		s := tick.NewShare("s", func(ctx context.Context, k string) (int, error) {
			time.Sleep(time.Second)
			panic("kaboom")
		})
		ctx := tick.WithHook(t.Context(), r.hook())
		var outs []<-chan shareResult
		for range 3 {
			outs = append(outs, shareDo(s, ctx, "k"))
		}
		for _, out := range outs {
			wantPanicError(t, (<-out).err, "s", "kaboom")
		}
		if r.count() != 1 {
			t.Fatalf("reported %d times, want 1", r.count())
		}
	})

	bubble(t, "panic is logged without a hook", func(t *testing.T) {
		l := captureLogs(t)
		s := tick.NewShare("s", func(ctx context.Context, k string) (int, error) { panic("kaboom") })
		_, err := s.Do(t.Context(), "k")
		wantPanicError(t, err, "s", "kaboom")
		if l.count() != 1 {
			t.Fatalf("logged %d panics, want 1", l.count())
		}
	})

	bubble(t, "panic is reported even if the caller left", func(t *testing.T) {
		var r reports
		s := tick.NewShare("s", func(ctx context.Context, k string) (int, error) {
			<-ctx.Done()
			panic("late")
		})
		ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), r.hook()))
		a := shareDo(s, ctx, "k")
		synctest.Wait()
		cancel()
		// The only caller cancels the call, so the panic still reaches it.
		wantPanicError(t, (<-a).err, "s", "late")
		if r.count() != 1 {
			t.Fatalf("reported %d times, want 1", r.count())
		}
	})

	bubble(t, "goexit reaches every caller", func(t *testing.T) {
		s := tick.NewShare("s", func(ctx context.Context, k string) (int, error) {
			time.Sleep(time.Second)
			runtime.Goexit()
			return 1, nil
		})
		a, b := shareDo(s, t.Context(), "k"), shareDo(s, t.Context(), "k")
		wantIs(t, (<-a).err, tick.ErrGoexit)
		wantIs(t, (<-b).err, tick.ErrGoexit)
	})

	bubble(t, "a failed call is not remembered", func(t *testing.T) {
		var calls atomic.Int32
		s := tick.NewShare("s", func(ctx context.Context, k string) (int, error) {
			if calls.Add(1) == 1 {
				panic("first")
			}
			return 2, nil
		})
		_, err := s.Do(t.Context(), "k")
		wantPanicError(t, err, "s", "first")
		v, err := s.Do(t.Context(), "k")
		wantNil(t, err)
		if v != 2 {
			t.Fatalf("got %d, want 2", v)
		}
	})
}

func TestShareMisuse(t *testing.T) {
	wantPanic(t, func() { tick.NewShare[string, int]("s", nil) })
}

func TestShareRace(t *testing.T) {
	bubble(t, "mixed", func(t *testing.T) {
		var r reports
		hook := r.hook()
		s := tick.NewShare("s", func(ctx context.Context, k int) (int, error) {
			switch k % 5 {
			case 0:
				return k, nil
			case 1:
				return 0, errBoom
			case 2:
				panic("mixed")
			case 3:
				runtime.Goexit()
			}
			<-ctx.Done()
			return 0, ctx.Err()
		})
		var wg sync.WaitGroup
		for i := range 200 {
			wg.Go(func() {
				ctx := tick.WithHook(t.Context(), hook)
				// Keys that end 4 or 9 only end with a ctx.
				if i%3 == 0 || i%5 == 4 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, time.Duration(i%7)*time.Millisecond)
					defer cancel()
				}
				k := i % 10
				v, err := s.Do(ctx, k)
				switch k % 5 {
				case 0:
					if err == nil && v != k {
						t.Errorf("key %d got %d", k, v)
					}
				case 1:
					if err != nil && !errors.Is(err, errBoom) && !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("key %d: %v", k, err)
					}
				}
				time.Sleep(time.Duration(i%4) * time.Millisecond)
			})
		}
		wg.Wait()
	})
}

func ExampleShare() {
	s := tick.NewShare("load", func(ctx context.Context, id string) (string, error) {
		return "user " + id, nil
	})
	// Callers that ask for the same id while a call runs share it.
	v, err := s.Do(context.Background(), "42")
	fmt.Println(v, err)
	// Output: user 42 <nil>
}

func TestShareResultThatIsReady(t *testing.T) {
	bubble(t, "wins over the end of the context", func(t *testing.T) {
		s := tick.NewShare("s", func(_ context.Context, k int) (int, error) { time.Sleep(500 * time.Millisecond); return k, nil })
		for i := range 60 {
			first := make(chan error, 1)
			go func() { _, err := s.Do(t.Context(), i); first <- err }()
			synctest.Wait()
			got, err := s.Do(newLate(t.Context()), i)
			wantNil(t, err)
			if got != i {
				t.Fatalf("got %d", got)
			}
			wantNil(t, <-first)
		}
	})
}

func TestShareCycleMatchesNotStarted(t *testing.T) {
	bubble(t, "as nothing ran", func(t *testing.T) {
		var s *tick.Share[int, int]
		s = tick.NewShare("s", func(ctx context.Context, k int) (int, error) { return s.Do(ctx, k) })
		_, err := s.Do(t.Context(), 1)
		wantIs(t, err, tick.ErrShareCycle)
		wantIs(t, err, tick.ErrNotStarted)
	})
}

func TestShareKeyThatIsNotEqualToItself(t *testing.T) {
	bubble(t, "is not kept after the call", func(t *testing.T) {
		s := tick.NewShare("s", func(context.Context, float64) (int, error) { return 1, nil })
		for range 100 {
			_, err := s.Do(t.Context(), math.NaN())
			wantNil(t, err)
		}
		if n := reflect.ValueOf(s).Elem().FieldByName("calls").Len(); n != 0 {
			t.Fatalf("%d calls are kept", n)
		}
	})
}

func TestShareDoFromPanicked(t *testing.T) {
	bubble(t, "starts a new call for the same key", func(t *testing.T) {
		calls := 0
		s := tick.NewShare("s", func(context.Context, int) (int, error) {
			if calls++; calls == 1 {
				panic("p")
			}
			return calls, nil
		})
		var again int
		hook := &tick.Hook{Panicked: func(context.Context, *tick.PanicError) { again, _ = s.Do(context.Background(), 1) }}
		_, err := s.Do(tick.WithHook(t.Context(), hook), 1)
		wantPanicError(t, err, "s", "p")
		if again != 2 {
			t.Fatalf("got %d, want 2", again)
		}
	})
}
