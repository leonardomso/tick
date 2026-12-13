package share_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/share"
)

func goexitTask(context.Context) (int, error) { runtime.Goexit(); return 0, nil }

func TestShareLastLeaverGetsAll(t *testing.T) {
	for name, end := range map[string]func(){"panic": func() { panic("end") }, "goexit": runtime.Goexit} {
		check.Bubble(t, "that went wrong beside the cancel: "+name, func(t *testing.T) {
			var r check.Reports
			hook := r.Hook()
			hook.TaskEnd = func(context.Context, tick.TaskInfo, error) { end() }
			s := share.New("s", func(ctx context.Context, _ string) (int, error) {
				<-ctx.Done()
				return 0, errors.Join(ctx.Err(), tick.ErrNotStarted) // of a call inside this one, which did run
			})
			ctx, cancel := context.WithTimeout(tick.WithHook(t.Context(), hook), time.Second)
			defer cancel()
			_, err := s.Do(ctx, "k")
			check.Is(t, err, context.DeadlineExceeded)
			check.NotIs(t, err, tick.ErrNotStarted)
			if name == "goexit" {
				check.Is(t, err, tick.ErrGoexit)
				return
			}
			check.PanicError(t, err, "s", "end")
			if r.Count() != 1 {
				t.Fatalf("reported %d times, want 1", r.Count())
			}
		})
	}

	check.Bubble(t, "but not the panic that canceled it as a new one", func(t *testing.T) {
		var r check.Reports
		s := share.New("s", func(ctx context.Context, _ int) (int, error) { <-ctx.Done(); return 0, context.Cause(ctx) })
		_, err := tick.Run(tick.WithHook(t.Context(), r.Hook()), 2, func(_ context.Context, g *tick.Group) (int, error) {
			g.Go("waits", func(ctx context.Context) (int, error) { return s.Do(ctx, 1) })
			g.Go("panics", func(context.Context) (int, error) { time.Sleep(time.Second); panic("p") })
			return 0, nil
		})
		check.PanicError(t, err, "panics", "p")
		if r.Count() != 0 {
			t.Fatalf("reported %d panics that Run returns", r.Count())
		}
	})

	check.Bubble(t, "and the result of a call that ignores the cancel", func(t *testing.T) {
		s := share.New("s", func(context.Context, int) (int, error) { time.Sleep(time.Minute); return 7, nil })
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		got, err := s.Do(ctx, 1)
		check.Nil(t, err)
		check.Elapsed(t, start, time.Minute)
		if got != 7 {
			t.Fatalf("got %d", got)
		}
	})

	check.Bubble(t, "and a panic with the error of the context", func(t *testing.T) {
		check.CaptureLogs(t)
		s := share.New("s", func(ctx context.Context, _ int) (int, error) { <-ctx.Done(); panic(ctx.Err()) })
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := s.Do(ctx, 1)
		check.PanicError(t, err, "s", context.Canceled)
		check.NotIs(t, err, context.Canceled)
	})
}

func TestShareHooksThatFail(t *testing.T) {
	// Each hook is slow, so that the second caller joins before the call ends.
	ends := map[string]func(){
		"panic":  func() { time.Sleep(time.Second); panic("hook") },
		"goexit": func() { time.Sleep(time.Second); runtime.Goexit() },
	}
	for end, fail := range ends {
		hooks := map[string]*tick.Hook{
			"TaskStart": {TaskStart: func(ctx context.Context, _ tick.TaskInfo) context.Context { fail(); return ctx }},
			"TaskEnd":   {TaskEnd: func(context.Context, tick.TaskInfo, error) { fail() }},
			"Panicked":  {Panicked: func(context.Context, *tick.PanicError) { fail() }},
		}
		for name, hook := range hooks {
			check.Bubble(t, name+" "+end, func(t *testing.T) {
				logs := check.CaptureLogs(t)
				s := share.New("s", func(context.Context, string) (int, error) {
					time.Sleep(time.Second)
					if name == "Panicked" {
						panic("task")
					}
					return 1, nil
				})
				ctx := tick.WithHook(t.Context(), hook)
				for range 2 { // the key is free again after a failure
					a, b := shareDo(ctx, s, "k"), shareDo(ctx, s, "k")
					for _, out := range []<-chan shareResult{a, b} {
						err := (<-out).err
						switch {
						case name == "Panicked":
							check.PanicError(t, err, "s", "task")
						case end == "goexit":
							check.Is(t, err, tick.ErrGoexit)
						default:
							check.PanicError(t, err, "s", "hook")
						}
					}
				}
				want := 0
				if end == "panic" {
					want = 2 // the panic of TaskStart or TaskEnd, once for each call
				}
				if name == "Panicked" {
					want *= 2 // that of the task, and that of Panicked
				}
				if logs.Count() != want {
					t.Fatalf("logged %d panics, want %d", logs.Count(), want)
				}
			})
		}
	}
}

func TestShareStrangeKeys(t *testing.T) {
	check.Bubble(t, "a key that cannot be compared panics at the caller and locks nothing", func(t *testing.T) {
		s := share.New("s", func(_ context.Context, key any) (string, error) {
			time.Sleep(time.Second)
			return fmt.Sprint(key), nil
		})
		check.Panics(t, func() { _, _ = s.Do(t.Context(), []int{1}) })
		running := make(chan error, 1)
		go func() { _, err := s.Do(t.Context(), 1); running <- err }()
		synctest.Wait()
		check.Panics(t, func() { _, _ = s.Do(t.Context(), struct{ v any }{func() {}}) })
		got, err := s.Do(t.Context(), "fine")
		check.Nil(t, err)
		if got != "fine" {
			t.Fatalf("got %q", got)
		}
		check.Nil(t, <-running)
	})

	check.Bubble(t, "inside a call it is a panic of the call", func(t *testing.T) {
		check.CaptureLogs(t)
		var s *share.Share[any, int]
		s = share.New("s", func(ctx context.Context, _ any) (int, error) { return s.Do(ctx, []int{1}) })
		_, err := s.Do(t.Context(), 1)
		if _, ok := errors.AsType[*tick.PanicError](err); !ok {
			t.Fatalf("got %v, want a PanicError", err)
		}
	})

	check.Bubble(t, "NaN is never shared, also inside another key", func(t *testing.T) {
		type point struct{ x, y any }
		for _, key := range []any{math.NaN(), point{1, math.NaN()}, [2]float64{0, math.NaN()}} {
			var calls atomic.Int32
			s := share.New("s", func(ctx context.Context, _ any) (int, error) {
				calls.Add(1)
				return check.UntilCanceled(ctx)
			})
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			var wg sync.WaitGroup
			for range 3 {
				wg.Go(func() {
					_, err := s.Do(ctx, key)
					check.Is(t, err, context.DeadlineExceeded)
				})
			}
			wg.Wait()
			cancel()
			if calls.Load() != 3 {
				t.Fatalf("%v: %d calls, want 3", key, calls.Load())
			}
		}
	})

	check.Bubble(t, "0 and -0 are one key", func(t *testing.T) {
		var calls atomic.Int32
		s := share.New("s", func(context.Context, float64) (int, error) { time.Sleep(time.Second); return int(calls.Add(1)), nil })
		var wg sync.WaitGroup
		for _, key := range []float64{0, math.Copysign(0, -1)} {
			wg.Go(func() { _, err := s.Do(t.Context(), key); check.Nil(t, err) })
		}
		wg.Wait()
		if calls.Load() != 1 {
			t.Fatalf("%d calls, want 1", calls.Load())
		}
	})
}

func TestShareCyclesAreFoundInTime(t *testing.T) {
	check.Bubble(t, "through three Shares, whoever comes last", func(t *testing.T) {
		for round := range 27 {
			var shares [3]*share.Share[int, int]
			for i := range shares {
				wait := time.Duration(round/[3]int{1, 3, 9}[i]%3) * time.Second
				shares[i] = share.New(fmt.Sprint("s", i), func(ctx context.Context, key int) (int, error) {
					time.Sleep(wait)
					return shares[(i+1)%3].Do(ctx, key)
				})
			}
			var wg sync.WaitGroup
			for _, s := range shares {
				wg.Go(func() { _, err := s.Do(t.Context(), 1); check.Is(t, err, share.ErrCycle) })
			}
			wg.Wait()
		}
	})

	check.Bubble(t, "with two waits for one call, of which one ends", func(t *testing.T) {
		var s *share.Share[string, int]
		s = share.New("s", func(ctx context.Context, key string) (int, error) {
			if key == "b" {
				time.Sleep(time.Minute)
				return s.Do(ctx, "a") // "a" still waits for "b", with its second Do
			}
			short, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			var wg sync.WaitGroup
			wg.Go(func() { _, err := s.Do(short, "b"); check.Is(t, err, context.DeadlineExceeded) })
			_, err := s.Do(ctx, "b")
			wg.Wait()
			return 0, err
		})
		_, err := s.Do(t.Context(), "a")
		check.Is(t, err, share.ErrCycle)
	})

	check.Bubble(t, "from another goroutine, with the context of the call", func(t *testing.T) {
		var s *share.Share[string, int]
		s = share.New("s", func(ctx context.Context, key string) (int, error) {
			out := make(chan error, 1)
			go func() { _, err := s.Do(ctx, map[string]string{"a": "b", "b": "a"}[key]); out <- err }()
			return 0, <-out
		})
		_, err := s.Do(t.Context(), "a")
		check.Is(t, err, share.ErrCycle)
	})

	check.Bubble(t, "and two calls that ask for a third are no cycle", func(t *testing.T) {
		var s *share.Share[int, int]
		s = share.New("s", func(ctx context.Context, key int) (int, error) {
			if key == 0 {
				time.Sleep(time.Second)
				return 5, nil
			}
			return s.Do(ctx, 0)
		})
		var wg sync.WaitGroup
		for key := range 20 {
			wg.Go(func() { _, err := s.Do(t.Context(), key); check.Nil(t, err) })
		}
		wg.Wait()
	})
}

func TestShareContextThatOutlivesItsCall(t *testing.T) {
	check.Bubble(t, "starts nothing", func(t *testing.T) {
		var kept context.Context
		s := share.New("s", func(ctx context.Context, _ int) (int, error) { kept = ctx; return 1, nil })
		_, err := s.Do(t.Context(), 1)
		check.Nil(t, err)
		_, err = s.Do(kept, 2)
		check.Is(t, err, tick.ErrNotStarted)
		check.Is(t, err, context.Canceled)
	})
	check.Bubble(t, "can be used in Panicked, also for the same key", func(t *testing.T) {
		calls := 0
		s := share.New("s", func(context.Context, int) (int, error) {
			if calls++; calls == 1 {
				panic("p")
			}
			return calls, nil
		})
		var again int
		var againErr error
		hook := &tick.Hook{Panicked: func(ctx context.Context, _ *tick.PanicError) { again, againErr = s.Do(ctx, 1) }}
		_, err := s.Do(tick.WithHook(t.Context(), hook), 1)
		check.PanicError(t, err, "s", "p")
		check.Nil(t, againErr)
		if again != 2 {
			t.Fatalf("got %d, want 2", again)
		}
	})
}

func TestShareCancelAtEachMoment(t *testing.T) {
	// The function asks for a second key after one second, and that one ends
	// after two. The caller can leave before, at the same time as, and after each step.
	check.Bubble(t, "returns at that moment or with the result", func(t *testing.T) {
		for half := range 8 {
			for range 20 { // steps at the same time come in a random order
				var s *share.Share[int, int]
				var live atomic.Int32
				s = share.New("s", func(ctx context.Context, key int) (int, error) {
					live.Add(1)
					defer live.Add(-1)
					select {
					case <-time.After(time.Second):
					case <-ctx.Done():
						return 0, ctx.Err()
					}
					if key == 1 {
						return s.Do(ctx, 2)
					}
					return 9, nil
				})
				ctx, cancel := context.WithTimeout(t.Context(), time.Duration(half)*500*time.Millisecond)
				start := time.Now()
				got, err := s.Do(ctx, 1)
				took := time.Since(start)
				cancel()
				switch {
				case live.Load() != 0:
					t.Fatalf("%d calls still run", live.Load())
				case err == nil && (got != 9 || took != 2*time.Second):
					t.Fatalf("got %d after %v", got, took)
				case err != nil:
					check.Is(t, err, context.DeadlineExceeded)
					check.Elapsed(t, start, time.Duration(half)*500*time.Millisecond)
				}
				if err == nil && half < 4 || err != nil && half > 4 {
					t.Fatalf("a limit of %v gave %v", time.Duration(half)*500*time.Millisecond, err)
				}
				if half == 0 {
					check.Is(t, err, tick.ErrNotStarted)
				}
			}
		}
	})
}

// An old call that ends must not take the new call for its key out of the map.
func TestShareKeepsTheNewCall(t *testing.T) {
	// The calls after the first one take a minute. A caller that comes later
	// than the end of the old call must join the second one.
	const newCall = time.Minute
	check.Bubble(t, "when a canceled call ends", func(t *testing.T) {
		var calls atomic.Int32
		s := share.New("s", func(ctx context.Context, _ string) (int, error) {
			n := int(calls.Add(1))
			if n == 1 {
				<-ctx.Done()
				time.Sleep(time.Second)
				return 0, ctx.Err()
			}
			time.Sleep(newCall)
			return n, nil
		})
		short, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		old := shareDo(short, s, "k")
		time.Sleep(time.Second + time.Millisecond)
		second := shareDo(t.Context(), s, "k")
		check.Is(t, (<-old).err, context.DeadlineExceeded)
		third := shareDo(t.Context(), s, "k")
		if a, b := <-second, <-third; a.val != 2 || b.val != 2 {
			t.Fatalf("got %+v and %+v, want the result of the second call", a, b)
		}
	})
	check.Bubble(t, "when the last caller leaves a call that reports its panic", func(t *testing.T) {
		var calls atomic.Int32
		s := share.New("s", func(context.Context, string) (int, error) {
			n := int(calls.Add(1))
			if n == 1 {
				panic("p")
			}
			time.Sleep(newCall)
			return n, nil
		})
		hook := &tick.Hook{Panicked: func(context.Context, *tick.PanicError) { time.Sleep(2 * time.Second) }}
		short, cancel := context.WithTimeout(tick.WithHook(t.Context(), hook), time.Second)
		defer cancel()
		old := shareDo(short, s, "k")
		synctest.Wait()
		second := shareDo(t.Context(), s, "k")
		check.PanicError(t, (<-old).err, "s", "p")
		third := shareDo(t.Context(), s, "k")
		if a, b := <-second, <-third; a.val != 2 || b.val != 2 {
			t.Fatalf("got %+v and %+v, want the result of the second call", a, b)
		}
	})
}

func TestShareAllLeaveAtOnce(t *testing.T) {
	check.Bubble(t, "and one of them waits for the call", func(t *testing.T) {
		const callers = 100
		for range 20 {
			var cancels, waited atomic.Int32
			s := share.New("s", func(ctx context.Context, _ int) (int, error) {
				<-ctx.Done()
				cancels.Add(1)
				time.Sleep(time.Second)
				return 0, ctx.Err()
			})
			ctx, cancel := context.WithCancel(t.Context())
			start := time.Now()
			var wg sync.WaitGroup
			for range callers {
				wg.Go(func() {
					_, err := s.Do(ctx, 1)
					check.Is(t, err, context.Canceled)
					if time.Since(start) > 0 {
						waited.Add(1)
					}
				})
			}
			synctest.Wait()
			cancel()
			wg.Wait()
			if cancels.Load() != 1 || waited.Load() != 1 {
				t.Fatalf("%d cancels, and %d callers waited", cancels.Load(), waited.Load())
			}
		}
	})
}

// This test has a real clock, so that callers come during each step of a cancel.
func TestShareNobodySeesTheCancelOfAnother(t *testing.T) {
	s := share.New("s", func(ctx context.Context, _ int) (int, error) {
		for range 20 {
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			runtime.Gosched()
		}
		return 1, nil
	})
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for round := range 2000 {
				if i%2 == 0 { // stays
					got, err := s.Do(context.Background(), 1)
					if err != nil || got != 1 {
						t.Errorf("a caller that stays got %d, %v", got, err)
						return
					}
					continue
				}
				ctx, cancel := context.WithCancel(context.Background())
				go func() {
					for range round % 30 {
						runtime.Gosched()
					}
					cancel()
				}()
				if _, err := s.Do(ctx, 1); err != nil && !errors.Is(err, context.Canceled) {
					t.Errorf("a caller that leaves got %v", err)
				}
			}
		})
	}
	wg.Wait()
}

// brokenError is an error of a user with a bug in one of its methods.
type brokenError struct{ method string }

func (e *brokenError) fail(method string) {
	if e.method == method {
		panic("broken " + method)
	}
}

func (e *brokenError) Error() string { e.fail("Error"); return "broken" }
func (e *brokenError) Unwrap() error { e.fail("Unwrap"); return nil }
func (e *brokenError) Is(error) bool { e.fail("Is"); return false }
func (e *brokenError) As(any) bool   { e.fail("As"); return false }

func TestShareErrorWhoseMethodPanics(t *testing.T) {
	for _, method := range []string{"Unwrap", "Is", "As"} {
		check.Bubble(t, method+" is a panic of the call", func(t *testing.T) {
			var r check.Reports
			s := share.New("s", func(context.Context, string) (int, error) {
				time.Sleep(time.Second)
				return 0, &brokenError{method}
			})
			ctx := tick.WithHook(t.Context(), r.Hook())
			a, b := shareDo(ctx, s, "k"), shareDo(ctx, s, "k")
			check.PanicError(t, (<-a).err, "s", "broken "+method)
			check.PanicError(t, (<-b).err, "s", "broken "+method)
			if r.Count() != 1 {
				t.Fatalf("reported %d times, want 1", r.Count())
			}
		})
		check.Bubble(t, method+" in the cause of the last caller still cancels the call", func(t *testing.T) {
			s := share.New("s", func(ctx context.Context, _ string) (int, error) { return check.UntilCanceled(ctx) })
			ctx, cancel := context.WithCancelCause(t.Context())
			out := make(chan error, 1)
			go func() {
				defer func() {
					if v := recover(); v != nil {
						out <- fmt.Errorf("panic: %v", v)
					}
				}()
				_, err := s.Do(ctx, "k")
				out <- err
			}()
			synctest.Wait()
			cancel(&brokenError{method})
			if err := <-out; err == nil {
				t.Error("a caller that left has no error")
			}
		}) // the bubble fails here if the call still runs
	}
}
