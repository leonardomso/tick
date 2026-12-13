package guard_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/guard"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/trace"
)

// limiterWait waits for a turn and returns the time of the start.
func limiterWait(t *testing.T, r *guard.RateLimiter, start time.Time) time.Duration {
	t.Helper()
	check.Nil(t, r.Wait(context.Background()))
	return time.Since(start)
}

func TestRateLimiterMisuse(t *testing.T) {
	check.Panics(t, func() { guard.NewRateLimiter(guard.RatePolicy{Count: 0, Per: time.Second, Burst: 1}) })
	check.Panics(t, func() { guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: 0, Burst: 1}) })
	check.Panics(t, func() { guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Second, Burst: 0}) })
	check.Panics(t, func() { guard.NewRateLimiter(guard.RatePolicy{Count: -1, Per: time.Second, Burst: 1}) })
}

func TestRateLimiterSpreadsStarts(t *testing.T) {
	check.Bubble(t, "even", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 10, Per: time.Second, Burst: 1})
		start := time.Now()
		for i := range 5 {
			if got, want := limiterWait(t, r, start), time.Duration(i)*100*time.Millisecond; got != want {
				t.Fatalf("start %d at %v, want %v", i, got, want)
			}
		}
	})
}

func TestRateLimiterBurst(t *testing.T) {
	check.Bubble(t, "burst then spread", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 10, Per: time.Second, Burst: 3})
		start := time.Now()
		for i := range 3 {
			if got := limiterWait(t, r, start); got != 0 {
				t.Fatalf("start %d of the burst at %v, want 0", i, got)
			}
		}
		for i := 1; i <= 3; i++ {
			if got, want := limiterWait(t, r, start), time.Duration(i)*100*time.Millisecond; got != want {
				t.Fatalf("start %d after the burst at %v, want %v", i, got, want)
			}
		}
	})
	check.Bubble(t, "quiet time refills but never past the burst", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 10, Per: time.Second, Burst: 3})
		for range 3 {
			check.Nil(t, r.Wait(context.Background()))
		}
		time.Sleep(time.Hour)
		start := time.Now()
		for i := range 3 {
			if got := limiterWait(t, r, start); got != 0 {
				t.Fatalf("start %d of the second burst at %v, want 0", i, got)
			}
		}
		if got, want := limiterWait(t, r, start), 100*time.Millisecond; got != want {
			t.Fatalf("fourth start at %v, want %v", got, want)
		}
	})
}

// The slots are exact, so the rate does not drift over a long run.
func TestRateLimiterLongRun(t *testing.T) {
	check.Bubble(t, "seven in a second for ten hours", func(t *testing.T) {
		const count, hours = 7, 10
		r := guard.NewRateLimiter(guard.RatePolicy{Count: count, Per: time.Second, Burst: 1})
		start := time.Now()
		total := count * hours * 3600
		for i := range total {
			want := time.Duration(int64(i) * int64(time.Second) / count)
			if got := limiterWait(t, r, start); got != want {
				t.Fatalf("start %d at %v, want %v", i, got, want)
			}
		}
		// One more start is exactly the whole run away.
		if got, want := limiterWait(t, r, start), hours*time.Hour; got != want {
			t.Fatalf("start %d at %v, want %v", total, got, want)
		}
	})
	check.Bubble(t, "three in seven seconds with a burst", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 3, Per: 7 * time.Second, Burst: 2})
		start := time.Now()
		const periods = 20000
		var last time.Duration
		for range periods * 3 {
			last = limiterWait(t, r, start)
		}
		// The first two starts are the burst, so the last start of the run is
		// one slot behind the schedule of a burst of 1.
		want := time.Duration(int64(periods*3-2) * int64(7*time.Second) / 3)
		if last != want {
			t.Fatalf("last start at %v, want %v", last, want)
		}
	})
}

func TestRateLimiterExtremeSettings(t *testing.T) {
	check.Bubble(t, "one in a year", func(t *testing.T) {
		const year = 365 * 24 * time.Hour
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: year, Burst: 1})
		start := time.Now()
		for i := range 4 {
			if got, want := limiterWait(t, r, start), time.Duration(i)*year; got != want {
				t.Fatalf("start %d at %v, want %v", i, got, want)
			}
		}
	})
	check.Bubble(t, "a billion in a second", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 1_000_000_000, Per: time.Second, Burst: 1})
		start := time.Now()
		for i := range 1000 {
			if got, want := limiterWait(t, r, start), time.Duration(i); got != want {
				t.Fatalf("start %d at %v, want %v", i, got, want)
			}
		}
	})
	check.Bubble(t, "more than a start in each nanosecond", func(t *testing.T) {
		r := guard.NewRateLimiterForTest(guard.RatePolicy{Count: math.MaxInt, Per: time.Nanosecond, Burst: 1})
		start := time.Now()
		for range 1000 {
			if got := limiterWait(t, r, start); got != 0 {
				t.Fatalf("start at %v, want no wait", got)
			}
		}
	})
	check.Bubble(t, "largest values", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: math.MaxInt, Per: time.Duration(math.MaxInt64), Burst: math.MaxInt})
		for range 100 {
			check.Nil(t, r.Wait(context.Background()))
		}
		// The next turn is a whole period away at most; it must not be in the
		// past because of an overflow.
		r = guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Duration(math.MaxInt64), Burst: 1})
		check.Nil(t, r.Wait(context.Background()))
		ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
		defer cancel()
		err := r.Wait(ctx)
		check.Is(t, err, context.DeadlineExceeded)
		check.Is(t, err, tick.ErrNotStarted)
	})
	check.Bubble(t, "huge burst", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Hour, Burst: math.MaxInt})
		start := time.Now()
		for range 1000 {
			if got := limiterWait(t, r, start); got != 0 {
				t.Fatalf("start at %v, want no wait", got)
			}
		}
	})
}

func TestRateLimiterServesInOrder(t *testing.T) {
	check.Bubble(t, "order of arrival", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Second, Burst: 1})
		check.Nil(t, r.Wait(context.Background()))
		var mu sync.Mutex
		var order []int
		var times []time.Duration
		start := time.Now()
		var wg sync.WaitGroup
		for i := range 5 {
			wg.Go(func() {
				check.Nil(t, r.Wait(context.Background()))
				mu.Lock()
				order = append(order, i)
				times = append(times, time.Since(start))
				mu.Unlock()
			})
			synctest.Wait() // the callers arrive one after the other
		}
		wg.Wait()
		for i := range 5 {
			if order[i] != i || times[i] != time.Duration(i+1)*time.Second {
				t.Fatalf("order %v at %v, want 0..4 at one second each", order, times)
			}
		}
	})
}

func TestRateLimiterDeadline(t *testing.T) {
	check.Bubble(t, "fails at once when the turn is after the deadline", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Minute, Burst: 1})
		check.Nil(t, r.Wait(context.Background()))
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		start := time.Now()
		err := r.Wait(ctx)
		check.Elapsed(t, start, 0)
		check.Is(t, err, context.DeadlineExceeded)
		check.Is(t, err, tick.ErrNotStarted)
		if ctx.Err() != nil {
			t.Fatal("Wait returned after the context had ended: it waited for nothing")
		}
	})
	check.Bubble(t, "waits when the turn is before the deadline", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Minute, Burst: 1})
		check.Nil(t, r.Wait(context.Background()))
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		start := time.Now()
		check.Nil(t, r.Wait(ctx))
		check.Elapsed(t, start, time.Minute)
	})
	check.Bubble(t, "a failed caller takes no turn", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Minute, Burst: 1})
		check.Nil(t, r.Wait(context.Background()))
		for range 5 {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			check.Is(t, r.Wait(ctx), context.DeadlineExceeded)
			cancel()
		}
		start := time.Now()
		check.Nil(t, r.Wait(context.Background()))
		check.Elapsed(t, start, time.Minute)
	})
	check.Bubble(t, "counts the callers that wait ahead", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Minute, Burst: 1})
		check.Nil(t, r.Wait(context.Background()))
		var wg sync.WaitGroup
		for range 2 {
			wg.Go(func() { check.Nil(t, r.Wait(context.Background())) })
			synctest.Wait()
		}
		// Two callers are ahead, so the turn is in three minutes.
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
		defer cancel()
		start := time.Now()
		check.Is(t, r.Wait(ctx), context.DeadlineExceeded)
		check.Elapsed(t, start, 0)
		ctx2, cancel2 := context.WithTimeout(context.Background(), 4*time.Minute)
		defer cancel2()
		check.Nil(t, r.Wait(ctx2))
		check.Elapsed(t, start, 3*time.Minute)
		wg.Wait()
	})
}

func TestRateLimiterCancel(t *testing.T) {
	check.Bubble(t, "a canceled caller gives its turn back", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Second, Burst: 1})
		check.Nil(t, r.Wait(context.Background()))
		start := time.Now()
		var mu sync.Mutex
		got := map[string]time.Duration{}
		var wg sync.WaitGroup
		run := func(name string, ctx context.Context) {
			wg.Go(func() {
				if err := r.Wait(ctx); err != nil {
					return
				}
				mu.Lock()
				got[name] = time.Since(start)
				mu.Unlock()
			})
			synctest.Wait()
		}
		ctxB, cancelB := context.WithCancel(context.Background())
		run("a", context.Background())
		run("b", ctxB)
		run("c", context.Background())
		run("d", context.Background())
		cancelB()
		wg.Wait()
		want := map[string]time.Duration{"a": time.Second, "c": 2 * time.Second, "d": 3 * time.Second}
		if len(got) != len(want) {
			t.Fatalf("starts %v, want %v", got, want)
		}
		for k, v := range want {
			if got[k] != v {
				t.Fatalf("starts %v, want %v", got, want)
			}
		}
	})
	check.Bubble(t, "the first in the queue cancels", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Second, Burst: 1})
		check.Nil(t, r.Wait(context.Background()))
		start := time.Now()
		ctxA, cancelA := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		wg.Go(func() { check.Is(t, r.Wait(ctxA), context.Canceled) })
		synctest.Wait()
		var at time.Duration
		wg.Go(func() { check.Nil(t, r.Wait(context.Background())); at = time.Since(start) })
		synctest.Wait()
		time.Sleep(300 * time.Millisecond)
		cancelA()
		wg.Wait()
		if at != time.Second {
			t.Fatalf("second caller started at %v, want 1s", at)
		}
	})
	check.Bubble(t, "the error has the context and its cause", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Hour, Burst: 1})
		check.Nil(t, r.Wait(context.Background()))
		cause := errors.New("shutting down")
		ctx, cancel := context.WithCancelCause(context.Background())
		errc := make(chan error)
		go func() { errc <- r.Wait(ctx) }()
		synctest.Wait()
		cancel(cause)
		err := <-errc
		check.Is(t, err, tick.ErrNotStarted)
		check.Is(t, err, context.Canceled)
		check.Is(t, err, cause)
	})
	check.Bubble(t, "a context that has ended takes no turn", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Minute, Burst: 1})
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := r.Wait(ctx)
		check.Is(t, err, tick.ErrNotStarted)
		check.Is(t, err, context.Canceled)
		start := time.Now()
		check.Nil(t, r.Wait(context.Background()))
		check.Elapsed(t, start, 0)
	})
	check.Bubble(t, "a waiter in the middle cancels while the first is timing", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Second, Burst: 1})
		check.Nil(t, r.Wait(context.Background()))
		ctxs := make([]context.CancelFunc, 3)
		var wg sync.WaitGroup
		for i := range 3 {
			ctx, cancel := context.WithCancel(context.Background())
			ctxs[i] = cancel
			wg.Go(func() { _ = r.Wait(ctx) })
			synctest.Wait()
		}
		// Tail, then middle, then first.
		ctxs[2]()
		ctxs[1]()
		ctxs[0]()
		wg.Wait()
		start := time.Now()
		check.Nil(t, r.Wait(context.Background()))
		check.Elapsed(t, start, time.Second)
	})
}

func TestRateLimiterWrap(t *testing.T) {
	check.Bubble(t, "waits, then calls", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Second, Burst: 1})
		f := r.Wrap(func(context.Context) (int, error) { return 7, nil })
		start := time.Now()
		for i := range 3 {
			v, err := f(context.Background())
			check.Nil(t, err)
			if v != 7 {
				t.Fatalf("got %d, want 7", v)
			}
			check.Elapsed(t, start, time.Duration(i)*time.Second)
		}
	})
	check.Bubble(t, "shares the limiter between tasks", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Second, Burst: 1})
		a := r.Wrap(check.Value("a"))
		b := r.Wrap(check.Value(2))
		start := time.Now()
		_, err := a(context.Background())
		check.Nil(t, err)
		_, err = b(context.Background())
		check.Nil(t, err)
		check.Elapsed(t, start, time.Second)
	})
	check.Bubble(t, "does not call f when the wait fails", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Hour, Burst: 1})
		check.Nil(t, r.Wait(context.Background()))
		called := false
		f := r.Wrap(func(context.Context) (int, error) { called = true; return 1, nil })
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := f(ctx)
		check.Is(t, err, tick.ErrNotStarted)
		check.Is(t, err, context.DeadlineExceeded)
		if called {
			t.Fatal("f was called")
		}
	})
	check.Bubble(t, "each attempt of Retry takes a turn", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Second, Burst: 1})
		var times []time.Duration
		start := time.Now()
		f := guard.Retry(guard.RetryPolicy{Attempts: 4, Backoff: soon()}, r.Wrap(func(context.Context) (int, error) {
			times = append(times, time.Since(start))
			return 0, check.ErrBoom
		}))
		_, err := f(context.Background())
		check.Is(t, err, check.ErrBoom)
		want := []time.Duration{0, time.Second, 2 * time.Second, 3 * time.Second}
		if fmt.Sprint(times) != fmt.Sprint(want) {
			t.Fatalf("attempts at %v, want %v", times, want)
		}
	})
}

// Wait on the path where a turn is free must not allocate.
func TestRateLimiterFreeTurnDoesNotAllocate(t *testing.T) {
	if trace.On {
		t.Skip("the trace allocates")
	}
	r := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Hour, Burst: math.MaxInt32})
	ctx := context.Background()
	if n := testing.AllocsPerRun(1000, func() { _ = r.Wait(ctx) }); n != 0 {
		t.Fatalf("Wait allocates %v times on a free turn, want 0", n)
	}
	task := r.Wrap(check.Value(1))
	if n := testing.AllocsPerRun(1000, func() { _, _ = task(ctx) }); n != 0 {
		t.Fatalf("a wrapped task allocates %v times on a free turn, want 0", n)
	}
}

func TestRateLimiterRace(t *testing.T) {
	check.Bubble(t, "mixed outcomes", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 50, Per: time.Second, Burst: 4})
		ctx, cancel := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		var mu sync.Mutex
		counts := map[string]int{}
		note := func(k string) { mu.Lock(); counts[k]++; mu.Unlock() }
		for i := range 200 {
			var f func(context.Context) (int, error)
			switch i % 5 {
			case 0:
				f = check.Value(1)
			case 1:
				f = check.Failure(check.ErrBoom)
			case 2:
				f = check.Panicking("boom")
			case 3:
				f = func(context.Context) (int, error) { runtime.Goexit(); return 0, nil }
			default:
				f = check.Value(2)
			}
			task := r.Wrap(f)
			wg.Go(func() {
				done := false
				defer func() {
					if v := recover(); v != nil {
						note("panic")
					} else if !done {
						note("goexit")
					}
				}()
				_, err := task(ctx)
				done = true
				switch {
				case err == nil:
					note("ok")
				case errors.Is(err, tick.ErrNotStarted):
					note("canceled")
				default:
					note("failed")
				}
			})
		}
		time.Sleep(time.Second)
		cancel()
		wg.Wait()
		if total := counts["ok"] + counts["failed"] + counts["panic"] + counts["goexit"] + counts["canceled"]; total != 200 {
			t.Fatalf("outcomes %v do not add up to 200", counts)
		}
		if counts["canceled"] == 0 || counts["ok"] == 0 || counts["panic"] == 0 || counts["goexit"] == 0 || counts["failed"] == 0 {
			t.Fatalf("outcomes %v miss a kind", counts)
		}
		// The limiter is whole after all of that.
		start := time.Now()
		check.Nil(t, r.Wait(context.Background()))
		if time.Since(start) > time.Second {
			t.Fatalf("limiter is stuck after cancels: waited %v", time.Since(start))
		}
	})
}

func TestRateLimiterNewCallerDoesNotJumpTheQueue(t *testing.T) {
	check.Bubble(t, "even if a turn is free at that moment", func(t *testing.T) {
		r := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Second, Burst: 1})
		check.Nil(t, r.Wait(t.Context()))
		var mu sync.Mutex
		var order []int
		wait := func(i int) {
			check.Nil(t, r.Wait(t.Context()))
			mu.Lock()
			order = append(order, i)
			mu.Unlock()
		}
		var wg sync.WaitGroup
		for i := range 3 {
			wg.Go(func() { wait(i) })
			synctest.Wait()
		}
		time.Sleep(1500 * time.Millisecond) // 0 has had its turn, 1 and 2 wait
		wg.Go(func() { wait(3) })
		wg.Wait()
		if !slices.Equal(order, []int{0, 1, 2, 3}) {
			t.Fatalf("got the order %v", order)
		}
	})
}

func TestRateLimiterDoesNotDrift(t *testing.T) {
	check.Bubble(t, "each start is the exact time, rounded down", func(t *testing.T) {
		r := guard.NewRateLimiterForTest(guard.RatePolicy{Count: 3, Per: 10, Burst: 1})
		start := time.Now()
		for i := range 100 {
			check.Nil(t, r.Wait(t.Context()))
			if got := time.Since(start); got != time.Duration(i*10/3) {
				t.Fatalf("start %d came after %v", i, got)
			}
		}
	})
}

// startsNow counts the starts that r allows at this moment, up to most.
func startsNow(t *testing.T, r *guard.RateLimiter, most int) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 1)
	defer cancel()
	for i := range most {
		if err := r.Wait(ctx); err != nil {
			check.Is(t, err, tick.ErrNotStarted)
			return i
		}
	}
	return most
}

func TestRateLimiterBurstLongerThanTheClock(t *testing.T) {
	const year = 365 * 24 * time.Hour
	for _, c := range []struct {
		count int
		per   time.Duration
		burst int
	}{
		{1, time.Duration(math.MaxInt64), 1},
		{1, time.Duration(math.MaxInt64), 2},
		{math.MaxInt32, time.Duration(math.MaxInt64), 100},
		{3, time.Duration(math.MaxInt64) / 2, 9},
		{1, year, 300},
		{1, time.Hour, 3_000_000}, // the burst is worth 342 years
	} {
		check.Bubble(t, fmt.Sprintf("%d in %v, %d at once", c.count, c.per, c.burst), func(t *testing.T) {
			r := guard.NewRateLimiter(guard.RatePolicy{Count: c.count, Per: c.per, Burst: c.burst})
			if got := startsNow(t, r, c.burst+100); got != c.burst {
				t.Fatalf("%d starts at once, want %d", got, c.burst)
			}
		})
	}
}

func ExampleRateLimiter_Wait() {
	limiter := guard.NewRateLimiter(guard.RatePolicy{
		Count: 100,
		Per:   time.Second,
		Burst: 1,
	})

	readPages := func(ctx context.Context) error {
		for page := range 3 {
			if err := limiter.Wait(ctx); err != nil {
				return err
			}
			fmt.Println("read page", page)
		}
		return nil
	}

	fmt.Println(readPages(context.Background()))
	// Output:
	// read page 0
	// read page 1
	// read page 2
	// <nil>
}

func ExampleRateLimiter() {
	ctx := context.Background()
	send := func(context.Context) (string, error) {
		return "sent", nil
	}

	// 100 calls in each second, spread evenly.
	limiter := guard.NewRateLimiter(guard.RatePolicy{
		Count: 100,
		Per:   time.Second,
		Burst: 1,
	})
	sendInTurn := limiter.Wrap(send)

	answer, err := sendInTurn(ctx)

	fmt.Println(answer, err)
	// Output: sent <nil>
}
