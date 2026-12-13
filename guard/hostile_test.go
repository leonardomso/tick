package guard_test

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
	"github.com/leonardomso/tick/guard"
	"github.com/leonardomso/tick/internal/check"
)

const longest = time.Duration(math.MaxInt64)

type (
	intTask = func(context.Context) (int, error)
	wrapper struct {
		name string
		wrap func(intTask) intTask
	}
)

// wrappers returns one of each wrapper of the package, with its own state.
func wrappers() []wrapper {
	b := guard.NewBreaker(guard.BreakerPolicy{Failures: 3, Cooldown: time.Second})
	r := guard.NewRateLimiter(guard.RatePolicy{Count: 5, Per: time.Second, Burst: 2})
	return []wrapper{
		{"Timeout", func(f intTask) intTask { return guard.Timeout(5*time.Second, f) }},
		{"Retry", func(f intTask) intTask {
			return guard.Retry(guard.RetryPolicy{Attempts: 2, Backoff: tick.Backoff{Min: time.Second}}, f)
		}},
		{"Hedge", func(f intTask) intTask { return guard.Hedge(700*time.Millisecond, 2, f) }},
		{"Breaker", func(f intTask) intTask { return b.Wrap(f) }},
		{"RateLimiter", func(f intTask) intTask { return r.Wrap(f) }},
	}
}

// ending is how a call ended that could also panic or call runtime.Goexit.
type ending struct {
	val      int
	err      error
	panicked any
	goexit   bool
}

// callAlone runs f on its own goroutine, and waits for it.
func callAlone(ctx context.Context, f intTask) ending {
	e := ending{goexit: true}
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() {
			if v := recover(); v != nil {
				e.panicked, e.goexit = v, false
			}
		}()
		e.val, e.err = f(ctx)
		e.goexit = false
	}()
	<-done
	return e
}

// behaviors are the ways in which a task can end.
func behaviors() map[string]intTask {
	return map[string]intTask{
		"value":         check.Value(7),
		"late value":    check.After(3 * time.Second),
		"failure":       check.Failure(check.ErrBoom),
		"not started":   check.Failure(tick.ErrNotStarted),
		"panic":         check.Panicking("p"),
		"late panic":    func(ctx context.Context) (int, error) { <-ctx.Done(); panic("p") },
		"goexit":        func(context.Context) (int, error) { runtime.Goexit(); return 7, nil },
		"until the end": check.UntilCanceled,
		"deaf":          func(context.Context) (int, error) { time.Sleep(8 * time.Second); return 0, check.ErrBoom },
	}
}

// keepsContract checks what the error of each stack of wrappers must say: if
// the task ran, and that the context ended.
func keepsContract(ctx context.Context, t *testing.T, e ending, calls int) {
	t.Helper()
	if e.err == nil {
		return
	}
	if errors.Is(e.err, tick.ErrNotStarted) && calls > 0 {
		t.Fatalf("%d calls ran, but the error is %v", calls, e.err)
	}
	if calls == 0 && !errors.Is(e.err, tick.ErrNotStarted) {
		t.Fatalf("no call ran, but the error is %v", e.err)
	}
	ownError := e.err == tick.ErrNotStarted // of the task, and not of a wrapper
	if calls == 0 && ctx.Err() != nil && !ownError && !errors.Is(e.err, ctx.Err()) && !errors.Is(e.err, guard.ErrBreakerOpen) &&
		!errors.Is(e.err, context.DeadlineExceeded) {
		t.Fatalf("the context ended, but the error is %v", e.err)
	}
}

func TestEveryWrapperAroundEveryOther(t *testing.T) {
	n := len(wrappers())
	for outer := range n {
		for middle := range n {
			for inner := range n {
				for kind, behavior := range behaviors() {
					w := wrappers()
					name := fmt.Sprintf("%s/%s/%s/%s", w[outer].name, w[middle].name, w[inner].name, kind)
					check.Bubble(t, name, func(t *testing.T) {
						var calls atomic.Int32
						task := w[outer].wrap(w[middle].wrap(w[inner].wrap(func(ctx context.Context) (int, error) {
							if kind != "not started" { // it says that nothing ran
								calls.Add(1)
							}
							return behavior(ctx)
						})))
						// Cancel at moments before, at and after each time that the wrappers use.
						for _, end := range []time.Duration{-1, 0, 700 * time.Millisecond, time.Second, 1700 * time.Millisecond, 5 * time.Second, time.Minute} {
							ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), new(check.Reports).Hook()))
							if end < 0 {
								cancel()
							}
							timer := time.AfterFunc(end, cancel)
							calls.Store(0)
							e := callAlone(ctx, task)
							keepsContract(ctx, t, e, int(calls.Load()))
							if e.err == nil && e.panicked == nil && !e.goexit && e.val != 7 && e.val != 1 {
								t.Fatalf("got the value %d", e.val)
							}
							if e.panicked != nil && e.panicked != "p" {
								t.Fatalf("panicked with %v", e.panicked)
							}
							if timer.Stop() {
								cancel()
							}
						}
					})
				}
			}
		}
	}
}

func TestOneStackManyCallers(t *testing.T) {
	check.Bubble(t, "each gets its own result", func(t *testing.T) {
		for round := range 5 {
			type key struct{}
			w := wrappers()
			task := func(ctx context.Context) (int, error) {
				v, _ := ctx.Value(key{}).(int)
				switch v % 7 {
				case 3:
					return 0, fmt.Errorf("%d: %w", v, check.ErrBoom)
				case 5:
					<-ctx.Done()
					return 0, ctx.Err()
				}
				time.Sleep(time.Duration(v%4) * 500 * time.Millisecond)
				return v, nil
			}
			for i := range w {
				task = w[(i+round)%len(w)].wrap(task)
			}
			var wg sync.WaitGroup
			for v := range 200 {
				wg.Go(func() {
					ctx, cancel := context.WithTimeout(context.WithValue(t.Context(), key{}, v), time.Duration(v%30)*time.Second)
					defer cancel()
					got, err := task(ctx)
					if err == nil && (got != v || v%7 == 3 || v%7 == 5) {
						t.Errorf("caller %d got %d", v, got)
					}
				})
			}
			wg.Wait()
		}
	})
}

func TestTimeoutOddDurations(t *testing.T) {
	for _, d := range []time.Duration{0, -1, math.MinInt64} {
		check.Bubble(t, d.String(), func(t *testing.T) {
			start := time.Now()
			_, err := guard.Timeout(d, check.UntilCanceled)(t.Context())
			check.Is(t, err, context.DeadlineExceeded)
			check.Elapsed(t, start, 0)
		})
	}
	check.Bubble(t, "the longest", func(t *testing.T) {
		v, err := guard.Timeout(longest, check.After(100*365*24*time.Hour))(t.Context())
		check.Nil(t, err)
		if v != 1 {
			t.Fatalf("got %d", v)
		}
	})
}

func TestRetryOddBackoff(t *testing.T) {
	for _, c := range []struct {
		b         tick.Backoff
		from, to  time.Duration // of the sum of 99 waits
		wantsStop bool
	}{
		{b: tick.Backoff{Min: time.Microsecond, Max: time.Microsecond}, from: 49 * time.Microsecond, to: 99 * time.Microsecond},
		{b: tick.Backoff{Min: time.Hour, Max: time.Second}, from: 49 * time.Second, to: 99 * time.Second},
		{b: tick.Backoff{Min: time.Microsecond, Max: -1}, wantsStop: true}, // doubles without a maximum
		{b: tick.Backoff{Min: longest}, wantsStop: true},
		{b: tick.Backoff{Min: longest, Max: longest}, wantsStop: true},
	} {
		check.Bubble(t, fmt.Sprintf("%d to %d", c.b.Min, c.b.Max), func(t *testing.T) {
			var calls int
			last := time.Now()
			ctx, cancel := context.WithTimeout(t.Context(), 100*365*24*time.Hour)
			defer cancel()
			start := time.Now()
			_, err := guard.Retry(guard.RetryPolicy{Attempts: 100, Backoff: c.b}, func(context.Context) (int, error) {
				if calls++; time.Since(last) < 0 {
					t.Error("the clock went back")
				}
				return 0, check.ErrBoom
			})(ctx)
			check.Is(t, err, check.ErrBoom)
			if c.wantsStop {
				check.Is(t, err, context.DeadlineExceeded)
				return
			}
			if d := time.Since(start); calls != 100 || d < c.from || d > c.to {
				t.Fatalf("%d calls in %v, want 100 in %v to %v", calls, d, c.from, c.to)
			}
		})
	}
	check.Bubble(t, "a short wait and no end still sees the cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		calls := 0
		_, err := guard.Retry(guard.RetryPolicy{Attempts: math.MaxInt, Backoff: soon()}, func(context.Context) (int, error) {
			if calls++; calls == 10_000 {
				cancel()
			}
			return 0, check.ErrBoom
		})(ctx)
		check.Is(t, err, context.Canceled)
		if calls != 10_000 {
			t.Fatalf("%d calls after the cancel", calls-10_000)
		}
	})
}

func TestRetryIfThatDoesNotReturn(t *testing.T) {
	check.Bubble(t, "ends the caller", func(t *testing.T) {
		panics := guard.Retry(guard.RetryPolicy{Attempts: 3, Backoff: soon(), RetryIf: func(error) bool { panic("if") }}, check.Failure(check.ErrBoom))
		if e := callAlone(t.Context(), panics); e.panicked != "if" {
			t.Fatalf("got %+v", e)
		}
		exits := guard.Retry(guard.RetryPolicy{
			Attempts: 3,
			Backoff:  soon(),
			RetryIf:  func(error) bool { runtime.Goexit(); return true },
		}, check.Failure(check.ErrBoom))
		if e := callAlone(t.Context(), exits); !e.goexit {
			t.Fatalf("got %+v", e)
		}
	})
}

func TestHedgeOddDelays(t *testing.T) {
	check.Bubble(t, "the longest delay never starts a copy", func(t *testing.T) {
		f, calls := hedgeCalls()
		_, err := guard.Hedge(longest, 3, f)(ctx0(t, 100*365*24*time.Hour))
		check.Is(t, err, context.DeadlineExceeded)
		if calls.Load() != 1 {
			t.Fatalf("%d calls", calls.Load())
		}
	})
	check.Bubble(t, "no delay starts all copies, and not one more", func(t *testing.T) {
		f, calls := hedgeCalls()
		_, err := guard.Hedge(0, 500, f)(ctx0(t, time.Second))
		check.Is(t, err, context.DeadlineExceeded)
		if calls.Load() != 500 {
			t.Fatalf("%d calls, want 500", calls.Load())
		}
	})
}

func TestHedgeCancelAtEachMoment(t *testing.T) {
	const delay, work, attempts = 10 * time.Microsecond, 25 * time.Microsecond, 4
	for at := time.Duration(0); at <= 40; at++ {
		check.Bubble(t, at.String(), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			var calls, running atomic.Int32
			time.AfterFunc(at, cancel)
			start := time.Now()
			v, err := guard.Hedge(delay, attempts, func(ctx context.Context) (int, error) {
				calls.Add(1)
				running.Add(1)
				defer running.Add(-1)
				return hedgeAfter(work, 7, nil)(ctx)
			})(ctx)
			if running.Load() != 0 {
				t.Fatalf("%d copies still run", running.Load())
			}
			if at < work {
				check.Is(t, err, context.Canceled)
				check.Elapsed(t, start, at)
			} else if at > work && (err != nil || v != 7) {
				t.Fatalf("got %d, %v", v, err)
			}
			if most := int32(min(at, work)/delay) + 1; calls.Load() > most {
				t.Fatalf("%d calls, want at most %d", calls.Load(), most)
			}
		})
	}
}

func TestHedgeHostileHooks(t *testing.T) {
	stops := map[string]func(){"panic": func() { panic("hook") }, "goexit": runtime.Goexit}
	for how, stop := range stops {
		for kind, behavior := range behaviors() {
			for _, where := range []string{"start", "end", "panicked"} {
				check.Bubble(t, where+"/"+how+"/"+kind, func(t *testing.T) {
					check.CaptureLogs(t)
					var running atomic.Int32
					hook := &tick.Hook{Panicked: func(context.Context, *tick.PanicError) {}}
					switch where {
					case "start":
						hook.TaskStart = func(ctx context.Context, _ tick.TaskInfo) context.Context { stop(); return ctx }
					case "end":
						hook.TaskEnd = func(context.Context, tick.TaskInfo, error) { stop() }
					case "panicked":
						hook.Panicked = func(context.Context, *tick.PanicError) { stop() }
					}
					e := callAlone(tick.WithHook(ctx0(t, time.Minute), hook), guard.Hedge(time.Second, 3, func(ctx context.Context) (int, error) {
						running.Add(1)
						defer running.Add(-1)
						return behavior(ctx)
					}))
					if running.Load() != 0 {
						t.Fatal("a copy still runs")
					}
					if e.panicked != nil {
						t.Fatalf("Hedge panicked with %v", e.panicked)
					}
					if where == "start" && e.err == nil && !e.goexit {
						t.Fatal("the hook stopped each copy, but Hedge has no error")
					}
				})
			}
		}
	}
}

func TestBreakerOddSettings(t *testing.T) {
	check.Bubble(t, "the longest cooldown does not end at once", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: longest})
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1)
		breakerWantOpen(t, b.Wrap(check.Value(1)))
		time.Sleep(200 * 365 * 24 * time.Hour)
		breakerWantOpen(t, b.Wrap(check.Value(1)))
	})
	check.Bubble(t, "the shortest cooldown", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: time.Microsecond})
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1)
		breakerWantOpen(t, b.Wrap(check.Value(1)))
		time.Sleep(time.Microsecond)
		_, err := b.Wrap(check.Value(1))(t.Context())
		check.Nil(t, err)
	})
	check.Bubble(t, "the most failures never open it", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: math.MaxInt, Cooldown: time.Microsecond})
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 100_000)
	})
	check.Bubble(t, "Goexit in FailIf counts as a failure", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: time.Second, FailIf: func(error) bool { runtime.Goexit(); return false }})
		if e := callAlone(t.Context(), b.Wrap(check.Failure(check.ErrBoom))); !e.goexit {
			t.Fatalf("got %+v", e)
		}
		breakerWantOpen(t, b.Wrap(check.Value(1)))
	})
	check.Bubble(t, "a call through its own breaker", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: time.Second})
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1)
		time.Sleep(time.Second)
		v, err := b.Wrap(func(context.Context) (int, error) { // the trial
			breakerWantOpen(t, b.Wrap(check.Value(1)))
			return 3, nil
		})(t.Context())
		if v != 3 || err != nil {
			t.Fatalf("got %d, %v", v, err)
		}
	})
}

func TestBreakerOldResultsDuringTrials(t *testing.T) {
	check.Bubble(t, "never change a newer state", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: time.Second})
		const olds = 6
		release := make(chan error)
		slow := b.Wrap(func(context.Context) (int, error) { return 1, <-release })
		var wg sync.WaitGroup
		for range olds {
			wg.Go(func() { _, _ = slow(t.Context()) })
		}
		synctest.Wait()
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1)
		for i := range olds {
			time.Sleep(time.Second)
			trial := make(chan error)
			wg.Go(func() { _, _ = b.Wrap(func(context.Context) (int, error) { return 1, <-trial })(t.Context()) })
			synctest.Wait()
			if i%2 == 0 {
				release <- nil // must not close the breaker
			} else {
				release <- check.ErrBoom // must not end the trial
			}
			synctest.Wait()
			breakerWantOpen(t, b.Wrap(check.Value(1)))
			trial <- check.ErrBoom
			synctest.Wait()
			breakerWantOpen(t, b.Wrap(check.Value(1)))
		}
		wg.Wait()
	})
}

func TestRateLimiterLongIdle(t *testing.T) {
	const year = 365 * 24 * time.Hour
	check.Bubble(t, "gives one burst, and then the rate", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 7, Per: time.Second, Burst: 3})
		for range 5 {
			time.Sleep(50 * year)
			if got := startsNow(t, r, 10); got != 3 {
				t.Fatalf("%d starts at once, want 3", got)
			}
			start := time.Now()
			for i := 1; i <= 7; i++ {
				check.Nil(t, r.Wait(t.Context()))
				check.Elapsed(t, start, time.Duration(i)*time.Second/7)
			}
		}
	})
}

func TestRateLimiterMillionsOfTurns(t *testing.T) {
	check.Bubble(t, "do not drift", func(t *testing.T) {
		const count, turns = 999_983, 2_000_000 // a prime, so that each slot is a fraction
		r := guard.NewRateLimiter(guard.RatePolicy{Count: count, Per: time.Second, Burst: 1})
		start := time.Now()
		for i := range int64(turns) {
			if err := r.Wait(t.Context()); err != nil {
				t.Fatal(err)
			}
			if got, want := int64(time.Since(start)), i*int64(time.Second)/count; got != want {
				t.Fatalf("start %d at %d, want %d", i, got, want)
			}
		}
	})
}

func TestRateLimiterCancelAtEachMoment(t *testing.T) {
	const callers, per = 4, 5
	for who := range callers {
		for at := time.Duration(1); at <= callers*per+1; at++ {
			check.Bubble(t, fmt.Sprintf("caller %d at %d", who, at), func(t *testing.T) {
				r := guard.NewRateLimiterForTest(guard.RatePolicy{Count: 1, Per: per, Burst: 1})
				check.Nil(t, r.Wait(t.Context()))
				start := time.Now()
				var got [callers]time.Duration
				var wg sync.WaitGroup
				for i := range callers {
					ctx, cancel := context.WithCancel(t.Context())
					if i == who {
						time.AfterFunc(at, cancel)
					}
					wg.Go(func() {
						defer cancel()
						if r.Wait(ctx) == nil {
							got[i] = time.Since(start)
						}
					})
					synctest.Wait()
				}
				wg.Wait()
				// At the moment of its turn, the caller can start or leave.
				turn := time.Duration(0)
				for i, d := range got {
					if i == who && d == 0 && at <= time.Duration(i+1)*per {
						continue
					}
					if turn += per; d != turn {
						t.Fatalf("starts at %v", got)
					}
				}
			})
		}
	}
}

func TestRateLimiterManyCancelAtOnce(t *testing.T) {
	check.Bubble(t, "the next caller gets the turn", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Second, Burst: 1})
		check.Nil(t, r.Wait(t.Context()))
		start := time.Now()
		ctx, cancel := context.WithCancel(t.Context())
		var canceled atomic.Int32
		var last time.Duration
		var wg sync.WaitGroup
		for i := range 5000 {
			wg.Go(func() {
				if i == 2500 {
					time.Sleep(time.Millisecond) // it arrives in the middle of the others
					check.Nil(t, r.Wait(t.Context()))
					last = time.Since(start)
					return
				}
				if i > 2500 {
					time.Sleep(2 * time.Millisecond)
				}
				check.Is(t, r.Wait(ctx), context.Canceled)
				canceled.Add(1)
			})
		}
		time.Sleep(500 * time.Millisecond)
		cancel()
		wg.Wait()
		if canceled.Load() != 4999 || last != time.Second {
			t.Fatalf("%d callers were canceled, and the last one started at %v", canceled.Load(), last)
		}
	})
}
