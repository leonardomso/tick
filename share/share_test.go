package share_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/share"
)

// shareResult is what one caller of Share.Do got.
type shareResult struct {
	val int
	err error
}

// shareDo calls Do in a goroutine of the bubble and sends the result.
func shareDo(ctx context.Context, s *share.Share[string, int], key string) <-chan shareResult {
	out := make(chan shareResult, 1)
	go func() {
		v, err := s.Do(ctx, key)
		out <- shareResult{v, err}
	}()
	return out
}

func TestShareJoinsCallers(t *testing.T) {
	check.Bubble(t, "one call", func(t *testing.T) {
		var calls atomic.Int32
		s := share.New("s", func(_ context.Context, key string) (int, error) {
			calls.Add(1)
			time.Sleep(time.Second)
			return len(key), nil
		})
		outs := make([]<-chan shareResult, 0, 5)
		for range 5 {
			outs = append(outs, shareDo(t.Context(), s, "abc"))
		}
		for _, out := range outs {
			r := <-out
			check.Nil(t, r.err)
			if r.val != 3 {
				t.Fatalf("got %d, want 3", r.val)
			}
		}
		if calls.Load() != 1 {
			t.Fatalf("f ran %d times, want 1", calls.Load())
		}
	})

	check.Bubble(t, "not a cache", func(t *testing.T) {
		var calls atomic.Int32
		s := share.New("s", func(context.Context, string) (int, error) {
			return int(calls.Add(1)), nil
		})
		for want := 1; want <= 3; want++ {
			v, err := s.Do(t.Context(), "k")
			check.Nil(t, err)
			if v != want {
				t.Fatalf("got %d, want %d", v, want)
			}
		}
	})

	check.Bubble(t, "different keys run independently", func(t *testing.T) {
		var started sync.WaitGroup
		started.Add(2)
		release := make(chan struct{})
		s := share.New("s", func(_ context.Context, key string) (int, error) {
			started.Done()
			started.Wait() // returns only if both keys run at the same time
			<-release
			return len(key), nil
		})
		a, b := shareDo(t.Context(), s, "a"), shareDo(t.Context(), s, "bb")
		synctest.Wait()
		close(release)
		if r := <-a; r.err != nil || r.val != 1 {
			t.Fatalf("a: %+v", r)
		}
		if r := <-b; r.err != nil || r.val != 2 {
			t.Fatalf("b: %+v", r)
		}
	})

	check.Bubble(t, "error goes to every caller", func(t *testing.T) {
		s := share.New("s", func(context.Context, string) (int, error) {
			time.Sleep(time.Second)
			return 0, check.ErrBoom
		})
		a, b := shareDo(t.Context(), s, "k"), shareDo(t.Context(), s, "k")
		check.Is(t, (<-a).err, check.ErrBoom)
		check.Is(t, (<-b).err, check.ErrBoom)
	})
}

func TestShareLeave(t *testing.T) {
	check.Bubble(t, "a leaver goes at once and the call goes on", func(t *testing.T) {
		release := make(chan struct{})
		var canceled atomic.Bool
		s := share.New("s", func(ctx context.Context, _ string) (int, error) {
			select {
			case <-release:
				return 7, nil
			case <-ctx.Done():
				canceled.Store(true)
				return 0, ctx.Err()
			}
		})
		ctxA, cancelA := context.WithCancel(t.Context())
		a, b := shareDo(ctxA, s, "k"), shareDo(t.Context(), s, "k")
		synctest.Wait()
		start := time.Now()
		cancelA()
		r := <-a
		check.Elapsed(t, start, 0)
		check.Is(t, r.err, context.Canceled)
		synctest.Wait()
		if canceled.Load() {
			t.Fatal("the call was canceled while another caller waited")
		}
		close(release)
		if r := <-b; r.err != nil || r.val != 7 {
			t.Fatalf("b: %+v", r)
		}
	})

	check.Bubble(t, "the last leaver cancels the call and waits", func(t *testing.T) {
		var cause error
		s := share.New("s", func(ctx context.Context, _ string) (int, error) {
			<-ctx.Done()
			cause = context.Cause(ctx)
			time.Sleep(time.Second)
			return 0, ctx.Err()
		})
		errStop := errors.New("stop")
		ctx, cancel := context.WithCancelCause(t.Context())
		a := shareDo(ctx, s, "k")
		synctest.Wait()
		start := time.Now()
		cancel(errStop)
		r := <-a
		check.Elapsed(t, start, time.Second)
		check.Is(t, r.err, context.Canceled)
		check.Is(t, r.err, errStop)
		check.Is(t, cause, errStop)
	})

	check.Bubble(t, "both leave, the second cancels", func(t *testing.T) {
		s := share.New("s", func(ctx context.Context, _ string) (int, error) {
			<-ctx.Done()
			time.Sleep(time.Second)
			return 0, ctx.Err()
		})
		ctxA, cancelA := context.WithCancel(t.Context())
		ctxB, cancelB := context.WithCancel(t.Context())
		a, b := shareDo(ctxA, s, "k"), shareDo(ctxB, s, "k")
		synctest.Wait()
		cancelA()
		check.Is(t, (<-a).err, context.Canceled)
		start := time.Now()
		cancelB()
		check.Is(t, (<-b).err, context.Canceled)
		check.Elapsed(t, start, time.Second)
	})

	check.Bubble(t, "a newcomer during the end starts a fresh call", func(t *testing.T) {
		var calls atomic.Int32
		s := share.New("s", func(ctx context.Context, _ string) (int, error) {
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
		a := shareDo(ctxA, s, "k")
		synctest.Wait()
		cancelA()
		synctest.Wait() // the first call is ending
		b := shareDo(t.Context(), s, "k")
		check.Is(t, (<-a).err, context.Canceled)
		r := <-b
		if r.err != nil || r.val != 2 {
			t.Fatalf("got %+v, want the result of a second call", r)
		}
	})

	check.Bubble(t, "a ready result wins over a ctx that ends", func(t *testing.T) {
		for range 100 {
			release := make(chan struct{})
			s := share.New("s", func(context.Context, string) (int, error) {
				<-release
				return 5, nil
			})
			ctx, cancel := context.WithCancel(t.Context())
			a := shareDo(ctx, s, "k")
			synctest.Wait()
			close(release)
			cancel() // before the caller runs again, so both are ready
			synctest.Wait()
			if r := <-a; r.err != nil || r.val != 5 {
				t.Fatalf("got %+v, want the result", r)
			}
		}
	})

	check.Bubble(t, "an ended ctx neither starts nor joins", func(t *testing.T) {
		var calls atomic.Int32
		release := make(chan struct{})
		s := share.New("s", func(ctx context.Context, _ string) (int, error) {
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
		check.Is(t, err, tick.ErrNotStarted)
		check.Is(t, err, context.Canceled)
		if calls.Load() != 0 {
			t.Fatal("f ran for an ended ctx")
		}

		// It does not join a running call either: a joiner that counted
		// would keep the call alive after the real caller left.
		ctxA, cancelA := context.WithCancel(t.Context())
		a := shareDo(ctxA, s, "k")
		synctest.Wait()
		_, err = s.Do(ctx, "k")
		check.Is(t, err, tick.ErrNotStarted)
		cancelA()
		check.Is(t, (<-a).err, context.Canceled)
	})
}

func TestShareContext(t *testing.T) {
	type key struct{}
	check.Bubble(t, "no values of callers, but the hook", func(t *testing.T) {
		var r check.Reports
		var starts atomic.Int32
		hook := r.Hook()
		hook.TaskStart = func(ctx context.Context, info tick.TaskInfo) context.Context {
			starts.Add(1)
			if info.Name != "s" {
				t.Errorf("task name %q", info.Name)
			}
			return ctx
		}
		var seen any
		s := share.New("s", func(ctx context.Context, _ string) (int, error) {
			seen = ctx.Value(key{})
			time.Sleep(time.Second)
			return 1, nil
		})
		ctx := context.WithValue(tick.WithHook(t.Context(), hook), key{}, "v")
		a := shareDo(ctx, s, "k")
		synctest.Wait()
		b := shareDo(t.Context(), s, "k")
		check.Nil(t, (<-a).err)
		check.Nil(t, (<-b).err)
		if seen != nil {
			t.Fatalf("the call sees the value %v of a caller", seen)
		}
		if starts.Load() != 1 {
			t.Fatalf("hook saw %d starts, want 1", starts.Load())
		}
	})

	check.Bubble(t, "the call has no cancel of its callers while one stays", func(t *testing.T) {
		s := share.New("s", func(ctx context.Context, _ string) (int, error) {
			time.Sleep(time.Second)
			return 1, ctx.Err()
		})
		ctxA, cancelA := context.WithCancel(t.Context())
		a, b := shareDo(ctxA, s, "k"), shareDo(t.Context(), s, "k")
		synctest.Wait()
		cancelA()
		check.Is(t, (<-a).err, context.Canceled)
		check.Nil(t, (<-b).err)
	})
}

func TestShareFailures(t *testing.T) {
	check.Bubble(t, "panic reaches every caller and is reported once", func(t *testing.T) {
		var r check.Reports
		s := share.New("s", func(context.Context, string) (int, error) {
			time.Sleep(time.Second)
			panic("kaboom")
		})
		ctx := tick.WithHook(t.Context(), r.Hook())
		outs := make([]<-chan shareResult, 0, 3)
		for range 3 {
			outs = append(outs, shareDo(ctx, s, "k"))
		}
		for _, out := range outs {
			check.PanicError(t, (<-out).err, "s", "kaboom")
		}
		if r.Count() != 1 {
			t.Fatalf("reported %d times, want 1", r.Count())
		}
	})

	check.Bubble(t, "panic is logged without a hook", func(t *testing.T) {
		l := check.CaptureLogs(t)
		s := share.New("s", func(context.Context, string) (int, error) { panic("kaboom") })
		_, err := s.Do(t.Context(), "k")
		check.PanicError(t, err, "s", "kaboom")
		if l.Count() != 1 {
			t.Fatalf("logged %d panics, want 1", l.Count())
		}
	})

	check.Bubble(t, "panic is reported even if the caller left", func(t *testing.T) {
		var r check.Reports
		s := share.New("s", func(ctx context.Context, _ string) (int, error) {
			<-ctx.Done()
			panic("late")
		})
		ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), r.Hook()))
		a := shareDo(ctx, s, "k")
		synctest.Wait()
		cancel()
		// The only caller cancels the call, so the panic still reaches it.
		check.PanicError(t, (<-a).err, "s", "late")
		if r.Count() != 1 {
			t.Fatalf("reported %d times, want 1", r.Count())
		}
	})

	check.Bubble(t, "goexit reaches every caller", func(t *testing.T) {
		s := share.New("s", func(context.Context, string) (int, error) {
			time.Sleep(time.Second)
			runtime.Goexit()
			return 1, nil
		})
		a, b := shareDo(t.Context(), s, "k"), shareDo(t.Context(), s, "k")
		check.Is(t, (<-a).err, tick.ErrGoexit)
		check.Is(t, (<-b).err, tick.ErrGoexit)
	})

	check.Bubble(t, "a failed call is not remembered", func(t *testing.T) {
		var calls atomic.Int32
		s := share.New("s", func(context.Context, string) (int, error) {
			if calls.Add(1) == 1 {
				panic("first")
			}
			return 2, nil
		})
		_, err := s.Do(t.Context(), "k")
		check.PanicError(t, err, "s", "first")
		v, err := s.Do(t.Context(), "k")
		check.Nil(t, err)
		if v != 2 {
			t.Fatalf("got %d, want 2", v)
		}
	})
}

func TestShareMisuse(t *testing.T) {
	check.Panics(t, func() { share.New[string, int]("s", nil) })
}

func TestShareRace(t *testing.T) {
	check.Bubble(t, "mixed", func(t *testing.T) {
		var r check.Reports
		hook := r.Hook()
		s := share.New("s", func(ctx context.Context, k int) (int, error) {
			switch k % 5 {
			case 0:
				return k, nil
			case 1:
				return 0, check.ErrBoom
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
					if err != nil && !errors.Is(err, check.ErrBoom) && !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("key %d: %v", k, err)
					}
				}
				time.Sleep(time.Duration(i%4) * time.Millisecond)
			})
		}
		wg.Wait()
	})
}

func TestShareResultThatIsReady(t *testing.T) {
	check.Bubble(t, "wins over the end of the context", func(t *testing.T) {
		s := share.New("s", func(_ context.Context, k int) (int, error) { time.Sleep(500 * time.Millisecond); return k, nil })
		for i := range 60 {
			first := make(chan error, 1)
			go func() { _, err := s.Do(t.Context(), i); first <- err }()
			synctest.Wait()
			got, err := s.Do(check.LateContext(t.Context()), i)
			check.Nil(t, err)
			if got != i {
				t.Fatalf("got %d", got)
			}
			check.Nil(t, <-first)
		}
	})
}

func TestShareCycleMatchesNotStarted(t *testing.T) {
	check.Bubble(t, "as nothing ran", func(t *testing.T) {
		var s *share.Share[int, int]
		s = share.New("s", func(ctx context.Context, k int) (int, error) { return s.Do(ctx, k) })
		_, err := s.Do(t.Context(), 1)
		check.Is(t, err, share.ErrCycle)
		check.Is(t, err, tick.ErrNotStarted)
	})
}

func TestShareKeyThatIsNotEqualToItself(t *testing.T) {
	check.Bubble(t, "is not kept after the call", func(t *testing.T) {
		s := share.New("s", func(context.Context, float64) (int, error) { return 1, nil })
		for range 100 {
			_, err := s.Do(t.Context(), math.NaN())
			check.Nil(t, err)
		}
		if n := reflect.ValueOf(s).Elem().FieldByName("calls").Len(); n != 0 {
			t.Fatalf("%d calls are kept", n)
		}
	})
}

func TestShareDoFromPanicked(t *testing.T) {
	check.Bubble(t, "starts a new call for the same key", func(t *testing.T) {
		calls := 0
		s := share.New("s", func(context.Context, int) (int, error) {
			if calls++; calls == 1 {
				panic("p")
			}
			return calls, nil
		})
		var again int
		hook := &tick.Hook{Panicked: func(context.Context, *tick.PanicError) { again, _ = s.Do(context.Background(), 1) }}
		_, err := s.Do(tick.WithHook(t.Context(), hook), 1)
		check.PanicError(t, err, "s", "p")
		if again != 2 {
			t.Fatalf("got %d, want 2", again)
		}
	})
}

func TestShareLastCallerDeadline(t *testing.T) {
	check.Bubble(t, "matches the deadline, not a cancel", func(t *testing.T) {
		s := share.New("s", func(ctx context.Context, _ int) (int, error) { return check.UntilCanceled(ctx) })
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := s.Do(ctx, 1)
		check.Is(t, err, context.DeadlineExceeded)
		if strings.Contains(err.Error(), "still running") {
			t.Fatalf("the call has ended, but the error says %q", err)
		}
	})
}

func TestShareCycle(t *testing.T) {
	// next maps a key to the key that its call asks for.
	build := func(next map[int]int) *share.Share[int, int] {
		var s *share.Share[int, int]
		s = share.New("s", func(ctx context.Context, key int) (int, error) {
			time.Sleep(time.Second)
			if n, ok := next[key]; ok {
				return s.Do(ctx, n)
			}
			return key, nil
		})
		return s
	}
	check.Bubble(t, "a key that needs itself", func(t *testing.T) {
		_, err := build(map[int]int{1: 1}).Do(t.Context(), 1)
		check.Is(t, err, share.ErrCycle)
	})
	check.Bubble(t, "two keys that need each other, started apart", func(t *testing.T) {
		s := build(map[int]int{1: 2, 2: 1})
		errs := make(chan error, 2)
		for key := 1; key <= 2; key++ {
			go func() { _, err := s.Do(t.Context(), key); errs <- err }()
		}
		for range 2 {
			check.Is(t, <-errs, share.ErrCycle)
		}
	})
	check.Bubble(t, "through a second Share", func(t *testing.T) {
		var a, b *share.Share[int, int]
		a = share.New("a", func(ctx context.Context, key int) (int, error) { return b.Do(ctx, key) })
		b = share.New("b", func(ctx context.Context, key int) (int, error) { return a.Do(ctx, key) })
		_, err := a.Do(t.Context(), 1)
		check.Is(t, err, share.ErrCycle)
	})
	check.Bubble(t, "a chain and a diamond are fine", func(t *testing.T) {
		s := build(map[int]int{1: 3, 2: 3, 3: 4})
		got, err := tick.Map(t.Context(), 4, "m", []int{1, 2, 3, 1}, s.Do)
		check.Nil(t, err)
		for _, v := range got {
			if v != 4 {
				t.Fatalf("got %v", got)
			}
		}
	})
}

func TestShareGraph(t *testing.T) {
	check.Bubble(t, "a wait that was given up is no longer in it", func(t *testing.T) {
		var s *share.Share[string, string]
		s = share.New("s", func(ctx context.Context, key string) (string, error) {
			if key == "a" {
				short, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
				_, err := s.Do(short, "b")
				check.Is(t, err, context.DeadlineExceeded)
				time.Sleep(time.Hour)
				return key, nil
			}
			time.Sleep(time.Minute)
			return s.Do(ctx, "a")
		})
		got, err := tick.Map(t.Context(), 2, "m", []string{"a", "b"}, s.Do)
		check.Nil(t, err)
		if got[1] != "a" {
			t.Fatalf("got %q", got)
		}
	})
	check.Bubble(t, "many paths to one call cost little", func(t *testing.T) {
		const levels = 40 // 2^40 paths
		type key struct{ level, side int }
		var s *share.Share[key, int]
		s = share.New("s", func(ctx context.Context, k key) (int, error) {
			if k.level == levels {
				time.Sleep(time.Hour)
				return 1, nil
			}
			next := k.level + 1
			got, err := tick.Map(ctx, 2, "m", []key{{next, 0}, {next, 1}}, s.Do)
			if err != nil {
				return 0, err
			}
			return got[0], nil
		})
		go func() { _, _ = s.Do(t.Context(), key{}) }()
		synctest.Wait()
		// This one joins a call that already waits for all the others.
		_, err := s.Do(t.Context(), key{-1, 0})
		check.Nil(t, err)
	})
}

// The call for one key can ask for another key.
func ExampleShare_Do() {
	ctx := context.Background()

	var prices *share.Share[string, int]

	priceOf := func(ctx context.Context, product string) (int, error) {
		if product == "cup" {
			return 5, nil
		}

		cup, err := prices.Do(ctx, "cup") // the ctx of this function
		if err != nil {
			return 0, err
		}
		return 4 * cup, nil
	}
	prices = share.New("price", priceOf)

	price, err := prices.Do(ctx, "set of 4 cups")

	fmt.Println(price, err)
	// Output: 20 <nil>
}

func ExampleShare() {
	ctx := context.Background()
	loadUser := func(_ context.Context, id string) (string, error) {
		return "user " + id, nil
	}

	// When the program starts:
	users := share.New("load-user", loadUser)

	// In each request:
	user, err := users.Do(ctx, "42")

	fmt.Println(user, err)
	// Output: user 42 <nil>
}

// The panic goes through both calls, and it is one panic.
func TestSharePanicInANestedCall(t *testing.T) {
	inner := share.New("inner", func(context.Context, string) (int, error) { panic("p") })
	outer := func(change func(context.Context) context.Context) *share.Share[string, int] {
		return share.New("outer", func(ctx context.Context, key string) (int, error) { return inner.Do(change(ctx), key) })
	}
	same := func(ctx context.Context) context.Context { return ctx }
	check.Bubble(t, "is reported once to a hook", func(t *testing.T) {
		var r check.Reports
		_, err := outer(same).Do(tick.WithHook(t.Context(), r.Hook()), "k")
		check.PanicError(t, err, "inner", "p")
		if r.Count() != 1 {
			t.Errorf("reported %d times, want 1", r.Count())
		}
	})
	check.Bubble(t, "is reported once by many calls that share it", func(t *testing.T) {
		var r check.Reports
		slow := share.New("slow", func(context.Context, string) (int, error) { time.Sleep(time.Second); panic("p") })
		many := share.New("many", func(ctx context.Context, _ int) (int, error) { return slow.Do(ctx, "k") })
		ctx := tick.WithHook(t.Context(), r.Hook())
		var wg sync.WaitGroup
		for key := range 20 {
			wg.Go(func() {
				_, err := many.Do(ctx, key)
				check.PanicError(t, err, "slow", "p")
			})
		}
		wg.Wait()
		if r.Count() != 1 {
			t.Errorf("reported %d times, want 1", r.Count())
		}
	})
	check.Bubble(t, "is logged once", func(t *testing.T) {
		logs := check.CaptureLogs(t)
		_, err := outer(same).Do(t.Context(), "k")
		check.PanicError(t, err, "inner", "p")
		if logs.Count() != 1 {
			t.Errorf("logged %d times, want 1", logs.Count())
		}
	})
	check.Bubble(t, "is reported to each of two hooks", func(t *testing.T) {
		var in, out check.Reports
		hook := in.Hook()
		_, err := outer(func(ctx context.Context) context.Context { return tick.WithHook(ctx, hook) }).Do(tick.WithHook(t.Context(), out.Hook()), "k")
		check.PanicError(t, err, "inner", "p")
		if in.Count() != 1 || out.Count() != 1 {
			t.Errorf("reported %d and %d times, want 1 and 1", in.Count(), out.Count())
		}
	})
}

func TestShareHookInTheCall(t *testing.T) {
	check.Bubble(t, "tasks inside the call have the hook of the first caller", func(t *testing.T) {
		var names []string
		hook := &tick.Hook{TaskStart: func(ctx context.Context, task tick.TaskInfo) context.Context {
			names = append(names, task.Name)
			return ctx
		}}
		s := share.New("outer", func(ctx context.Context, _ int) (int, error) {
			return tick.Race(ctx, 1, "inner", check.Value(1))
		})
		_, err := s.Do(tick.WithHook(t.Context(), hook), 1)
		check.Nil(t, err)
		if !slices.Equal(names, []string{"outer", "inner"}) {
			t.Errorf("the hook saw %v, want outer and inner", names)
		}
	})
}

// The call has the trace of the request that started it.
func ExampleNewWith() {
	type traceKey struct{}
	ctx := context.WithValue(context.Background(), traceKey{}, "trace 7")
	loadUser := func(ctx context.Context, id string) (string, error) {
		fmt.Println("load in", ctx.Value(traceKey{}))
		return "user " + id, nil
	}

	users := share.NewWith("load-user", loadUser, share.Policy{
		Values: share.FirstCaller,
	})

	user, err := users.Do(ctx, "42")

	fmt.Println(user, err)
	// Output:
	// load in trace 7
	// user 42 <nil>
}
