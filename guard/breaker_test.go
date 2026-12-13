package guard_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/guard"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/trace"
)

const breakerCooldown = 10 * time.Second

// breakerCalls counts how often a task ran.
type breakerCalls struct{ n int }

func (c *breakerCalls) fail(err error) func(context.Context) (int, error) {
	return func(context.Context) (int, error) { c.n++; return 0, err }
}

func (c *breakerCalls) ok(context.Context) (int, error) { c.n++; return 1, nil }

// breakerTrip fails calls until the breaker opens.
func breakerTrip(t *testing.T, call func(context.Context) (int, error), n int) {
	t.Helper()
	for range n {
		if _, err := call(context.Background()); !errors.Is(err, check.ErrBoom) {
			t.Fatalf("got %v, want the failure of the task", err)
		}
	}
}

func breakerWantOpen(t *testing.T, call func(context.Context) (int, error)) {
	t.Helper()
	_, err := call(context.Background())
	check.Is(t, err, guard.ErrBreakerOpen)
	check.Is(t, err, tick.ErrNotStarted)
}

func TestBreakerClosed(t *testing.T) {
	check.Bubble(t, "calls pass and return their result", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 2, Cooldown: breakerCooldown})
		got, err := b.Wrap(check.Value(7))(context.Background())
		check.Nil(t, err)
		if got != 7 {
			t.Fatalf("got %d, want 7", got)
		}
	})
	check.Bubble(t, "a failure below the limit changes nothing", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 3, Cooldown: breakerCooldown})
		var c breakerCalls
		bad := b.Wrap(c.fail(check.ErrBoom))
		breakerTrip(t, bad, 2)
		_, err := b.Wrap(c.fail(check.ErrBoom))(context.Background())
		check.Is(t, err, check.ErrBoom) // the third call still ran
	})
	check.Bubble(t, "a success sets the failures back to 0", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 3, Cooldown: breakerCooldown})
		var c breakerCalls
		bad, good := b.Wrap(c.fail(check.ErrBoom)), b.Wrap(c.ok)
		for range 3 {
			breakerTrip(t, bad, 2)
			if _, err := good(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		if c.n != 9 {
			t.Fatalf("ran %d calls, want 9: the breaker opened", c.n)
		}
	})
}

func TestBreakerOpen(t *testing.T) {
	check.Bubble(t, "opens after the failures in a row and refuses without running", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 3, Cooldown: breakerCooldown})
		var c breakerCalls
		call := b.Wrap(c.fail(check.ErrBoom))
		breakerTrip(t, call, 3)
		for range 5 {
			breakerWantOpen(t, call)
		}
		if c.n != 3 {
			t.Fatalf("ran %d calls, want 3", c.n)
		}
	})
	check.Bubble(t, "tasks of different types share the state", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1)
		_, err := b.Wrap(check.Value("text"))(context.Background())
		check.Is(t, err, guard.ErrBreakerOpen)
		_, err = b.Wrap(check.Value(1.5))(context.Background())
		check.Is(t, err, guard.ErrBreakerOpen)
	})
	check.Bubble(t, "another breaker is not affected", func(t *testing.T) {
		a := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		breakerTrip(t, a.Wrap(check.Failure(check.ErrBoom)), 1)
		if _, err := b.Wrap(check.Value(1))(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
	check.Bubble(t, "stays open until the cooldown has passed", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		var c breakerCalls
		breakerTrip(t, b.Wrap(c.fail(check.ErrBoom)), 1)
		time.Sleep(breakerCooldown - time.Nanosecond)
		breakerWantOpen(t, b.Wrap(c.ok))
		time.Sleep(time.Nanosecond)
		if _, err := b.Wrap(c.ok)(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestBreakerTrial(t *testing.T) {
	check.Bubble(t, "exactly one trial passes while the others are refused", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1)
		time.Sleep(breakerCooldown)
		release := make(chan struct{})
		done := make(chan error)
		go func() {
			_, err := b.Wrap(func(context.Context) (int, error) { <-release; return 1, nil })(context.Background())
			done <- err
		}()
		synctest.Wait()
		for range 3 {
			breakerWantOpen(t, b.Wrap(check.Value(1)))
		}
		close(release)
		check.Nil(t, <-done)
	})
	check.Bubble(t, "a successful trial closes the breaker", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 2, Cooldown: breakerCooldown})
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 2)
		time.Sleep(breakerCooldown)
		for range 4 {
			if _, err := b.Wrap(check.Value(1))(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		// The count started again from 0: one failure does not open it.
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1)
		_, err := b.Wrap(check.Value(1))(context.Background())
		check.Nil(t, err)
	})
	check.Bubble(t, "a failed trial opens it for another cooldown", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 5, Cooldown: breakerCooldown})
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 5)
		time.Sleep(breakerCooldown)
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1) // one failure is enough now
		time.Sleep(breakerCooldown - time.Nanosecond)
		breakerWantOpen(t, b.Wrap(check.Value(1)))
		time.Sleep(time.Nanosecond)
		if _, err := b.Wrap(check.Value(1))(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestBreakerFailIf(t *testing.T) {
	errSoft := errors.New("soft")
	policy := guard.BreakerPolicy{Failures: 2, Cooldown: breakerCooldown, FailIf: func(err error) bool { return !errors.Is(err, errSoft) }}
	check.Bubble(t, "an error that does not count never opens it", func(t *testing.T) {
		b := guard.NewBreaker(policy)
		for range 5 {
			_, err := b.Wrap(check.Failure(errSoft))(context.Background())
			check.Is(t, err, errSoft)
		}
	})
	check.Bubble(t, "an error that does not count sets the failures back to 0", func(t *testing.T) {
		b := guard.NewBreaker(policy)
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1)
		_, err := b.Wrap(check.Failure(errSoft))(context.Background())
		check.Is(t, err, errSoft)
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1)
		_, err = b.Wrap(check.Failure(check.ErrBoom))(context.Background())
		check.Is(t, err, check.ErrBoom) // still closed
	})
	check.Bubble(t, "an error that does not count closes the breaker as the trial", func(t *testing.T) {
		b := guard.NewBreaker(policy)
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 2)
		time.Sleep(breakerCooldown)
		_, err := b.Wrap(check.Failure(errSoft))(context.Background())
		check.Is(t, err, errSoft)
		_, err = b.Wrap(check.Value(1))(context.Background())
		check.Nil(t, err)
	})
	check.Bubble(t, "nil counts every error", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1)
		breakerWantOpen(t, b.Wrap(check.Value(1)))
	})
}

func TestBreakerCancel(t *testing.T) {
	check.Bubble(t, "a call that ended with its own context counts as nothing", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 2, Cooldown: breakerCooldown})
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1)
		for range 5 {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_, err := b.Wrap(check.UntilCanceled)(ctx)
			check.Is(t, err, context.Canceled)
		}
		// The count was kept: one more failure opens it.
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1)
		breakerWantOpen(t, b.Wrap(check.Value(1)))
	})
	check.Bubble(t, "a cause of the context counts as nothing too", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		ctx, cancel := context.WithCancelCause(context.Background())
		cancel(check.ErrBoom)
		_, err := b.Wrap(func(ctx context.Context) (int, error) { return 0, context.Cause(ctx) })(ctx)
		check.Is(t, err, check.ErrBoom)
		if _, err := b.Wrap(check.Value(1))(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
	check.Bubble(t, "a canceled trial leaves the next call to be the trial", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1)
		time.Sleep(breakerCooldown)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error)
		go func() { _, err := b.Wrap(check.UntilCanceled)(ctx); done <- err }()
		synctest.Wait()
		breakerWantOpen(t, b.Wrap(check.Value(1))) // the trial slot is taken
		cancel()
		check.Is(t, <-done, context.Canceled)
		var c breakerCalls
		if _, err := b.Wrap(c.ok)(context.Background()); err != nil || c.n != 1 {
			t.Fatalf("the next call did not run as the trial: %v, %d runs", err, c.n)
		}
		if _, err := b.Wrap(c.ok)(context.Background()); err != nil {
			t.Fatalf("the breaker did not close: %v", err)
		}
	})
	check.Bubble(t, "a deadline set inside the task is a failure", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		slow := b.Wrap(guard.Timeout(time.Second, check.UntilCanceled))
		_, err := slow(context.Background())
		check.Is(t, err, context.DeadlineExceeded)
		breakerWantOpen(t, b.Wrap(check.Value(1)))
	})
	check.Bubble(t, "a deadline of the caller's context counts as nothing", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := b.Wrap(check.UntilCanceled)(ctx)
		check.Is(t, err, context.DeadlineExceeded)
		if _, err := b.Wrap(check.Value(1))(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestBreakerPanic(t *testing.T) {
	never := guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown, FailIf: func(error) bool { return false }}
	recovered := func(call func(context.Context) (int, error)) (v any) {
		defer func() { v = recover() }()
		_, _ = call(context.Background())
		return nil
	}
	check.Bubble(t, "a panic goes on unchanged and counts whatever FailIf says", func(t *testing.T) {
		b := guard.NewBreaker(never)
		if got := recovered(b.Wrap(check.Panicking("kaput"))); got != "kaput" {
			t.Fatalf("recovered %v, want the original value", got)
		}
		breakerWantOpen(t, b.Wrap(check.Value(1)))
	})
	check.Bubble(t, "a panic in the trial does not leave the slot taken", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1)
		time.Sleep(breakerCooldown)
		recovered(b.Wrap(check.Panicking("kaput")))
		breakerWantOpen(t, b.Wrap(check.Value(1)))
		time.Sleep(breakerCooldown)
		if _, err := b.Wrap(check.Value(1))(context.Background()); err != nil {
			t.Fatalf("the next trial did not run: %v", err)
		}
	})
	check.Bubble(t, "a Goexit counts as a failure and frees the trial", func(t *testing.T) {
		b := guard.NewBreaker(never)
		exit := func(context.Context) (int, error) { runtime.Goexit(); return 0, nil }
		run := func() {
			done := make(chan struct{})
			go func() { defer close(done); _, _ = b.Wrap(exit)(context.Background()) }()
			<-done
		}
		run()
		breakerWantOpen(t, b.Wrap(check.Value(1)))
		time.Sleep(breakerCooldown)
		run() // the trial exits its goroutine
		breakerWantOpen(t, b.Wrap(check.Value(1)))
		time.Sleep(breakerCooldown)
		if _, err := b.Wrap(check.Value(1))(context.Background()); err != nil {
			t.Fatalf("the next trial did not run: %v", err)
		}
	})
	check.Bubble(t, "a returned PanicError counts whatever FailIf says", func(t *testing.T) {
		b := guard.NewBreaker(never)
		inner := guard.Timeout(time.Hour, check.Panicking("kaput"))
		_, err := tick.Run(context.Background(), 1, func(_ context.Context, g *tick.Group) (int, error) {
			return g.Go("inner", inner).Wait()
		})
		check.PanicError(t, err, "inner", "kaput")
		_, err = b.Wrap(check.Failure(err))(context.Background())
		check.PanicError(t, err, "inner", "kaput")
		breakerWantOpen(t, b.Wrap(check.Value(1)))
	})
	check.Bubble(t, "a panic in FailIf does not leave the trial slot taken", func(t *testing.T) {
		boom := true
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown, FailIf: func(error) bool {
			if boom {
				panic("in FailIf")
			}
			return true
		}})
		if got := recovered(b.Wrap(check.Failure(check.ErrBoom))); got != "in FailIf" {
			t.Fatalf("recovered %v", got)
		}
		boom = false
		breakerWantOpen(t, b.Wrap(check.Value(1)))
		time.Sleep(breakerCooldown)
		if _, err := b.Wrap(check.Value(1))(context.Background()); err != nil {
			t.Fatalf("the next trial did not run: %v", err)
		}
	})
}

func TestBreakerLateResult(t *testing.T) {
	// slow starts a call that returns what its channel gets.
	slow := func(b *guard.Breaker) (finish func(error), result func() error) {
		release, done := make(chan error), make(chan error, 1)
		go func() {
			_, err := b.Wrap(func(context.Context) (int, error) { return 0, <-release })(context.Background())
			done <- err
		}()
		synctest.Wait()
		return func(err error) { release <- err }, func() error { return <-done }
	}
	check.Bubble(t, "a late success does not close an open breaker", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		finish, result := slow(b)
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1)
		finish(nil)
		check.Nil(t, result())
		breakerWantOpen(t, b.Wrap(check.Value(1)))
	})
	check.Bubble(t, "a late failure does not open a closed breaker", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		finish, result := slow(b)
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1)
		time.Sleep(breakerCooldown)
		if _, err := b.Wrap(check.Value(1))(context.Background()); err != nil { // the trial closes it
			t.Fatal(err)
		}
		finish(check.ErrBoom)
		check.Is(t, result(), check.ErrBoom)
		if _, err := b.Wrap(check.Value(1))(context.Background()); err != nil {
			t.Fatalf("a stale failure opened the breaker: %v", err)
		}
	})
	check.Bubble(t, "a late result does not free or fail the trial", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		finish, result := slow(b)
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1)
		time.Sleep(breakerCooldown)
		release := make(chan struct{})
		done := make(chan error)
		go func() {
			_, err := b.Wrap(func(context.Context) (int, error) { <-release; return 1, nil })(context.Background())
			done <- err
		}()
		synctest.Wait()
		finish(check.ErrBoom) // arrives while the trial runs
		check.Is(t, result(), check.ErrBoom)
		breakerWantOpen(t, b.Wrap(check.Value(1))) // the slot is still taken
		close(release)
		check.Nil(t, <-done)
		if _, err := b.Wrap(check.Value(1))(context.Background()); err != nil {
			t.Fatalf("the trial did not close the breaker: %v", err)
		}
	})
}

func TestBreakerMisuse(t *testing.T) {
	for name, policy := range map[string]guard.BreakerPolicy{
		"no failures":     {Failures: 0, Cooldown: time.Second},
		"negative":        {Failures: -1, Cooldown: time.Second},
		"no cooldown":     {Failures: 1},
		"negative window": {Failures: 1, Cooldown: -time.Second},
	} {
		t.Run(name, func(t *testing.T) { check.Panics(t, func() { guard.NewBreaker(policy) }) })
	}
}

func TestBreakerNoAllocationsClosed(t *testing.T) {
	if trace.On {
		t.Skip("the trace allocates")
	}
	b := guard.NewBreaker(guard.BreakerPolicy{Failures: 2, Cooldown: breakerCooldown, FailIf: func(error) bool { return false }})
	ctx := context.Background()
	ok := b.Wrap(func(context.Context) (int, error) { return 1, nil })
	soft := b.Wrap(check.Failure(check.ErrBoom)) // does not count, so the breaker stays closed
	if n := testing.AllocsPerRun(1000, func() { _, _ = ok(ctx) }); n != 0 {
		t.Errorf("a successful call allocates %v times, want 0", n)
	}
	if n := testing.AllocsPerRun(1000, func() { _, _ = soft(ctx) }); n != 0 {
		t.Errorf("a failed call allocates %v times, want 0", n)
	}
	counting := guard.NewBreaker(guard.BreakerPolicy{Failures: 1 << 30, Cooldown: breakerCooldown})
	bad := counting.Wrap(check.Failure(check.ErrBoom))
	if n := testing.AllocsPerRun(1000, func() { _, _ = bad(ctx) }); n != 0 {
		t.Errorf("a counted failure allocates %v times, want 0", n)
	}
}

func TestBreakerRace(t *testing.T) {
	check.Bubble(t, "mixed outcomes from many goroutines", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 3, Cooldown: time.Second})
		var wg sync.WaitGroup
		for i := range 64 {
			wg.Go(func() {
				for j := range 20 {
					ctx, cancel := context.WithCancel(context.Background())
					switch (i + j) % 5 {
					case 0:
						_, _ = b.Wrap(check.Value(1))(ctx)
					case 1:
						_, _ = b.Wrap(check.Failure(check.ErrBoom))(ctx)
					case 2:
						func() {
							defer func() { _ = recover() }()
							_, _ = b.Wrap(check.Panicking("kaput"))(ctx)
						}()
					case 3:
						func() {
							done := make(chan struct{})
							go func() {
								defer close(done)
								_, _ = b.Wrap(func(context.Context) (int, error) { runtime.Goexit(); return 0, nil })(ctx)
							}()
							<-done
						}()
					case 4:
						cancel()
						_, _ = b.Wrap(check.UntilCanceled)(ctx)
					}
					cancel()
					time.Sleep(time.Duration(i%7) * 100 * time.Millisecond)
				}
			})
		}
		wg.Wait()
		// Whatever happened, the breaker still recovers.
		time.Sleep(time.Second)
		if _, err := b.Wrap(check.Value(1))(context.Background()); err != nil {
			t.Fatalf("the breaker is stuck: %v", err)
		}
	})
}

func TestBreakerTrialThatSucceeds(t *testing.T) {
	check.Bubble(t, "sets the count back to 0", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 2, Cooldown: time.Minute})
		for range 2 {
			_, _ = b.Wrap(check.Failure(check.ErrBoom))(t.Context())
		}
		time.Sleep(time.Minute)
		_, err := b.Wrap(check.Value(1))(t.Context())
		check.Nil(t, err)
		_, _ = b.Wrap(check.Failure(check.ErrBoom))(t.Context()) // one failure of two
		_, err = b.Wrap(check.Value(1))(t.Context())
		check.Nil(t, err)
	})
}

func TestBreakerTrialThatNeverRan(t *testing.T) {
	check.Bubble(t, "leaves the next call as the only trial", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: time.Minute})
		_, _ = b.Wrap(check.Failure(check.ErrBoom))(t.Context())
		time.Sleep(time.Minute)
		_, err := b.Wrap(check.Failure(tick.ErrNotStarted))(t.Context()) // never ran: neither
		check.Is(t, err, tick.ErrNotStarted)
		release := make(chan struct{})
		done := make(chan error)
		go func() {
			_, trialErr := b.Wrap(func(context.Context) (int, error) { <-release; return 1, nil })(t.Context())
			done <- trialErr
		}()
		synctest.Wait()
		_, err = b.Wrap(check.Value(1))(t.Context())
		check.Is(t, err, guard.ErrBreakerOpen)
		close(release)
		check.Nil(t, <-done)
	})
}

func TestBreakerIgnoresWorkThatNeverRan(t *testing.T) {
	check.Bubble(t, "such as a refusal of a rate limiter", func(t *testing.T) {
		limiter := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Hour, Burst: 1})
		breaker := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: time.Hour})
		call := breaker.Wrap(guard.Timeout(time.Second, limiter.Wrap(check.Value(1))))
		_, err := call(t.Context())
		check.Nil(t, err)
		for range 3 {
			_, err = call(t.Context())
			check.Is(t, err, tick.ErrNotStarted)
			check.NotIs(t, err, guard.ErrBreakerOpen)
		}
	})
}

// An answer such as "not found" shows that the service works.
func ExampleBreakerPolicy() {
	ctx := context.Background()
	errNotFound := errors.New("not found")
	find := func(context.Context) (string, error) {
		return "", errNotFound
	}

	serviceFailed := func(err error) bool {
		return !errors.Is(err, errNotFound)
	}
	breaker := guard.NewBreaker(guard.BreakerPolicy{
		Failures: 2,
		Cooldown: 30 * time.Second,
		FailIf:   serviceFailed,
	})

	findSafely := breaker.Wrap(find)
	for range 3 {
		_, err := findSafely(ctx)
		fmt.Println(err)
	}
	// Output:
	// not found
	// not found
	// not found
}

func ExampleBreaker() {
	ctx := context.Background()
	load := func(context.Context) (string, error) {
		return "", errors.New("unreachable")
	}

	breaker := guard.NewBreaker(guard.BreakerPolicy{
		Failures: 2,
		Cooldown: time.Minute,
	})
	loadSafely := breaker.Wrap(load)

	for range 3 {
		_, err := loadSafely(ctx)
		if errors.Is(err, guard.ErrBreakerOpen) {
			fmt.Println("the service is down, try again later")
			continue
		}
		fmt.Println("failed:", err)
	}
	// Output:
	// failed: unreachable
	// failed: unreachable
	// the service is down, try again later
}

// The log gets each change of the state.
func ExampleBreakerState() {
	ctx := context.Background()
	load := func(context.Context) (string, error) {
		return "", errors.New("unreachable")
	}

	logChange := func(from, to guard.BreakerState) {
		fmt.Println("the breaker was", from, "and is", to)
	}
	breaker := guard.NewBreaker(guard.BreakerPolicy{
		Failures:  2,
		Cooldown:  time.Minute,
		Successes: 3, // three good trials in a row close it
		OnChange:  logChange,
	})

	loadSafely := breaker.Wrap(load)
	for range 3 {
		_, _ = loadSafely(ctx)
	}

	healthy := breaker.State() == guard.BreakerClosed
	fmt.Println("healthy:", healthy)
	// Output:
	// the breaker was closed and is open
	// healthy: false
}

// The rows of a query come one by one, so no function contains the work.
func ExampleBreaker_Allow() {
	ctx := context.Background()
	readRow := func(context.Context) (string, error) {
		return "", io.ErrUnexpectedEOF
	}
	breaker := guard.NewBreaker(guard.BreakerPolicy{
		Failures: 1,
		Cooldown: time.Minute,
	})

	readRows := func(ctx context.Context) error {
		call, err := breaker.Allow(ctx)
		if err != nil {
			return err // the service is down
		}
		result := errors.New("the rows did not end") // also after a panic
		defer func() {
			call.Record(result)
		}()

		for range 3 {
			row, err := readRow(ctx)
			if err != nil {
				result = err
				return err
			}
			fmt.Println(row)
		}
		result = nil
		return nil
	}

	fmt.Println(readRows(ctx))
	fmt.Println(errors.Is(readRows(ctx), guard.ErrBreakerOpen))
	// Output:
	// unexpected EOF
	// true
}
