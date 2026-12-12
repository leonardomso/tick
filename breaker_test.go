package tick_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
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
		if _, err := call(context.Background()); !errors.Is(err, errBoom) {
			t.Fatalf("got %v, want the failure of the task", err)
		}
	}
}

func breakerWantOpen(t *testing.T, call func(context.Context) (int, error)) {
	t.Helper()
	_, err := call(context.Background())
	wantIs(t, err, tick.ErrBreakerOpen)
	wantIs(t, err, tick.ErrNotStarted)
}

func TestBreakerClosed(t *testing.T) {
	bubble(t, "calls pass and return their result", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 2, Cooldown: breakerCooldown})
		got, err := b.Wrap(value(7))(context.Background())
		wantNil(t, err)
		if got != 7 {
			t.Fatalf("got %d, want 7", got)
		}
	})
	bubble(t, "a failure below the limit changes nothing", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 3, Cooldown: breakerCooldown})
		var c breakerCalls
		bad := b.Wrap(c.fail(errBoom))
		breakerTrip(t, bad, 2)
		_, err := b.Wrap(c.fail(errBoom))(context.Background())
		wantIs(t, err, errBoom) // the third call still ran
	})
	bubble(t, "a success sets the failures back to 0", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 3, Cooldown: breakerCooldown})
		var c breakerCalls
		bad, good := b.Wrap(c.fail(errBoom)), b.Wrap(c.ok)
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
	bubble(t, "opens after the failures in a row and refuses without running", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 3, Cooldown: breakerCooldown})
		var c breakerCalls
		call := b.Wrap(c.fail(errBoom))
		breakerTrip(t, call, 3)
		for range 5 {
			breakerWantOpen(t, call)
		}
		if c.n != 3 {
			t.Fatalf("ran %d calls, want 3", c.n)
		}
	})
	bubble(t, "tasks of different types share the state", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		breakerTrip(t, b.Wrap(failure(errBoom)), 1)
		_, err := b.Wrap(value("text"))(context.Background())
		wantIs(t, err, tick.ErrBreakerOpen)
		_, err = b.Wrap(value(1.5))(context.Background())
		wantIs(t, err, tick.ErrBreakerOpen)
	})
	bubble(t, "another breaker is not affected", func(t *testing.T) {
		a := tick.NewBreaker(tick.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		breakerTrip(t, a.Wrap(failure(errBoom)), 1)
		if _, err := b.Wrap(value(1))(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
	bubble(t, "stays open until the cooldown has passed", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		var c breakerCalls
		breakerTrip(t, b.Wrap(c.fail(errBoom)), 1)
		time.Sleep(breakerCooldown - time.Nanosecond)
		breakerWantOpen(t, b.Wrap(c.ok))
		time.Sleep(time.Nanosecond)
		if _, err := b.Wrap(c.ok)(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestBreakerTrial(t *testing.T) {
	bubble(t, "exactly one trial passes while the others are refused", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		breakerTrip(t, b.Wrap(failure(errBoom)), 1)
		time.Sleep(breakerCooldown)
		release := make(chan struct{})
		done := make(chan error)
		go func() {
			_, err := b.Wrap(func(context.Context) (int, error) { <-release; return 1, nil })(context.Background())
			done <- err
		}()
		synctest.Wait()
		for range 3 {
			breakerWantOpen(t, b.Wrap(value(1)))
		}
		close(release)
		wantNil(t, <-done)
	})
	bubble(t, "a successful trial closes the breaker", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 2, Cooldown: breakerCooldown})
		breakerTrip(t, b.Wrap(failure(errBoom)), 2)
		time.Sleep(breakerCooldown)
		for range 4 {
			if _, err := b.Wrap(value(1))(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		// The count started again from 0: one failure does not open it.
		breakerTrip(t, b.Wrap(failure(errBoom)), 1)
		_, err := b.Wrap(value(1))(context.Background())
		wantNil(t, err)
	})
	bubble(t, "a failed trial opens it for another cooldown", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 5, Cooldown: breakerCooldown})
		breakerTrip(t, b.Wrap(failure(errBoom)), 5)
		time.Sleep(breakerCooldown)
		breakerTrip(t, b.Wrap(failure(errBoom)), 1) // one failure is enough now
		time.Sleep(breakerCooldown - time.Nanosecond)
		breakerWantOpen(t, b.Wrap(value(1)))
		time.Sleep(time.Nanosecond)
		if _, err := b.Wrap(value(1))(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestBreakerFailIf(t *testing.T) {
	errSoft := errors.New("soft")
	policy := tick.BreakerPolicy{Failures: 2, Cooldown: breakerCooldown, FailIf: func(err error) bool { return !errors.Is(err, errSoft) }}
	bubble(t, "an error that does not count never opens it", func(t *testing.T) {
		b := tick.NewBreaker(policy)
		for range 5 {
			_, err := b.Wrap(failure(errSoft))(context.Background())
			wantIs(t, err, errSoft)
		}
	})
	bubble(t, "an error that does not count sets the failures back to 0", func(t *testing.T) {
		b := tick.NewBreaker(policy)
		breakerTrip(t, b.Wrap(failure(errBoom)), 1)
		_, err := b.Wrap(failure(errSoft))(context.Background())
		wantIs(t, err, errSoft)
		breakerTrip(t, b.Wrap(failure(errBoom)), 1)
		_, err = b.Wrap(failure(errBoom))(context.Background())
		wantIs(t, err, errBoom) // still closed
	})
	bubble(t, "an error that does not count closes the breaker as the trial", func(t *testing.T) {
		b := tick.NewBreaker(policy)
		breakerTrip(t, b.Wrap(failure(errBoom)), 2)
		time.Sleep(breakerCooldown)
		_, err := b.Wrap(failure(errSoft))(context.Background())
		wantIs(t, err, errSoft)
		_, err = b.Wrap(value(1))(context.Background())
		wantNil(t, err)
	})
	bubble(t, "nil counts every error", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		breakerTrip(t, b.Wrap(failure(errBoom)), 1)
		breakerWantOpen(t, b.Wrap(value(1)))
	})
}

func TestBreakerCancel(t *testing.T) {
	bubble(t, "a call that ended with its own context counts as nothing", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 2, Cooldown: breakerCooldown})
		breakerTrip(t, b.Wrap(failure(errBoom)), 1)
		for range 5 {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_, err := b.Wrap(untilCanceled)(ctx)
			wantIs(t, err, context.Canceled)
		}
		// The count was kept: one more failure opens it.
		breakerTrip(t, b.Wrap(failure(errBoom)), 1)
		breakerWantOpen(t, b.Wrap(value(1)))
	})
	bubble(t, "a cause of the context counts as nothing too", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		ctx, cancel := context.WithCancelCause(context.Background())
		cancel(errBoom)
		_, err := b.Wrap(func(ctx context.Context) (int, error) { return 0, context.Cause(ctx) })(ctx)
		wantIs(t, err, errBoom)
		if _, err := b.Wrap(value(1))(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
	bubble(t, "a canceled trial leaves the next call to be the trial", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		breakerTrip(t, b.Wrap(failure(errBoom)), 1)
		time.Sleep(breakerCooldown)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error)
		go func() { _, err := b.Wrap(untilCanceled)(ctx); done <- err }()
		synctest.Wait()
		breakerWantOpen(t, b.Wrap(value(1))) // the trial slot is taken
		cancel()
		wantIs(t, <-done, context.Canceled)
		var c breakerCalls
		if _, err := b.Wrap(c.ok)(context.Background()); err != nil || c.n != 1 {
			t.Fatalf("the next call did not run as the trial: %v, %d runs", err, c.n)
		}
		if _, err := b.Wrap(c.ok)(context.Background()); err != nil {
			t.Fatalf("the breaker did not close: %v", err)
		}
	})
	bubble(t, "a deadline set inside the task is a failure", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		slow := b.Wrap(tick.Timeout(time.Second, untilCanceled))
		_, err := slow(context.Background())
		wantIs(t, err, context.DeadlineExceeded)
		breakerWantOpen(t, b.Wrap(value(1)))
	})
	bubble(t, "a deadline of the caller's context counts as nothing", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := b.Wrap(untilCanceled)(ctx)
		wantIs(t, err, context.DeadlineExceeded)
		if _, err := b.Wrap(value(1))(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestBreakerPanic(t *testing.T) {
	never := tick.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown, FailIf: func(error) bool { return false }}
	recovered := func(call func(context.Context) (int, error)) (v any) {
		defer func() { v = recover() }()
		_, _ = call(context.Background())
		return nil
	}
	bubble(t, "a panic goes on unchanged and counts whatever FailIf says", func(t *testing.T) {
		b := tick.NewBreaker(never)
		if got := recovered(b.Wrap(panicking("kaput"))); got != "kaput" {
			t.Fatalf("recovered %v, want the original value", got)
		}
		breakerWantOpen(t, b.Wrap(value(1)))
	})
	bubble(t, "a panic in the trial does not leave the slot taken", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		breakerTrip(t, b.Wrap(failure(errBoom)), 1)
		time.Sleep(breakerCooldown)
		recovered(b.Wrap(panicking("kaput")))
		breakerWantOpen(t, b.Wrap(value(1)))
		time.Sleep(breakerCooldown)
		if _, err := b.Wrap(value(1))(context.Background()); err != nil {
			t.Fatalf("the next trial did not run: %v", err)
		}
	})
	bubble(t, "a Goexit counts as a failure and frees the trial", func(t *testing.T) {
		b := tick.NewBreaker(never)
		exit := func(context.Context) (int, error) { runtime.Goexit(); return 0, nil }
		run := func() {
			done := make(chan struct{})
			go func() { defer close(done); _, _ = b.Wrap(exit)(context.Background()) }()
			<-done
		}
		run()
		breakerWantOpen(t, b.Wrap(value(1)))
		time.Sleep(breakerCooldown)
		run() // the trial exits its goroutine
		breakerWantOpen(t, b.Wrap(value(1)))
		time.Sleep(breakerCooldown)
		if _, err := b.Wrap(value(1))(context.Background()); err != nil {
			t.Fatalf("the next trial did not run: %v", err)
		}
	})
	bubble(t, "a returned PanicError counts whatever FailIf says", func(t *testing.T) {
		b := tick.NewBreaker(never)
		inner := tick.Timeout(time.Hour, panicking("kaput"))
		_, err := tick.Run(context.Background(), 1, func(g *tick.Group) (int, error) {
			return g.Go("inner", inner).Wait()
		})
		wantPanicError(t, err, "inner", "kaput")
		_, err = b.Wrap(failure(err))(context.Background())
		wantPanicError(t, err, "inner", "kaput")
		breakerWantOpen(t, b.Wrap(value(1)))
	})
	bubble(t, "a panic in FailIf does not leave the trial slot taken", func(t *testing.T) {
		boom := true
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown, FailIf: func(error) bool {
			if boom {
				panic("in FailIf")
			}
			return true
		}})
		if got := recovered(b.Wrap(failure(errBoom))); got != "in FailIf" {
			t.Fatalf("recovered %v", got)
		}
		boom = false
		breakerWantOpen(t, b.Wrap(value(1)))
		time.Sleep(breakerCooldown)
		if _, err := b.Wrap(value(1))(context.Background()); err != nil {
			t.Fatalf("the next trial did not run: %v", err)
		}
	})
}

func TestBreakerLateResult(t *testing.T) {
	// slow starts a call that returns what its channel gets.
	slow := func(b *tick.Breaker) (finish func(error), result func() error) {
		release, done := make(chan error), make(chan error, 1)
		go func() {
			_, err := b.Wrap(func(context.Context) (int, error) { return 0, <-release })(context.Background())
			done <- err
		}()
		synctest.Wait()
		return func(err error) { release <- err }, func() error { return <-done }
	}
	bubble(t, "a late success does not close an open breaker", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		finish, result := slow(b)
		breakerTrip(t, b.Wrap(failure(errBoom)), 1)
		finish(nil)
		wantNil(t, result())
		breakerWantOpen(t, b.Wrap(value(1)))
	})
	bubble(t, "a late failure does not open a closed breaker", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		finish, result := slow(b)
		breakerTrip(t, b.Wrap(failure(errBoom)), 1)
		time.Sleep(breakerCooldown)
		if _, err := b.Wrap(value(1))(context.Background()); err != nil { // the trial closes it
			t.Fatal(err)
		}
		finish(errBoom)
		wantIs(t, result(), errBoom)
		if _, err := b.Wrap(value(1))(context.Background()); err != nil {
			t.Fatalf("a stale failure opened the breaker: %v", err)
		}
	})
	bubble(t, "a late result does not free or fail the trial", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		finish, result := slow(b)
		breakerTrip(t, b.Wrap(failure(errBoom)), 1)
		time.Sleep(breakerCooldown)
		release := make(chan struct{})
		done := make(chan error)
		go func() {
			_, err := b.Wrap(func(context.Context) (int, error) { <-release; return 1, nil })(context.Background())
			done <- err
		}()
		synctest.Wait()
		finish(errBoom) // arrives while the trial runs
		wantIs(t, result(), errBoom)
		breakerWantOpen(t, b.Wrap(value(1))) // the slot is still taken
		close(release)
		wantNil(t, <-done)
		if _, err := b.Wrap(value(1))(context.Background()); err != nil {
			t.Fatalf("the trial did not close the breaker: %v", err)
		}
	})
}

func TestBreakerMisuse(t *testing.T) {
	for name, policy := range map[string]tick.BreakerPolicy{
		"no failures":     {Failures: 0, Cooldown: time.Second},
		"negative":        {Failures: -1, Cooldown: time.Second},
		"no cooldown":     {Failures: 1},
		"negative window": {Failures: 1, Cooldown: -time.Second},
	} {
		t.Run(name, func(t *testing.T) { wantPanic(t, func() { tick.NewBreaker(policy) }) })
	}
}

func TestBreakerNoAllocationsClosed(t *testing.T) {
	b := tick.NewBreaker(tick.BreakerPolicy{Failures: 2, Cooldown: breakerCooldown, FailIf: func(error) bool { return false }})
	ctx := context.Background()
	ok := b.Wrap(func(context.Context) (int, error) { return 1, nil })
	soft := b.Wrap(failure(errBoom)) // does not count, so the breaker stays closed
	if n := testing.AllocsPerRun(1000, func() { _, _ = ok(ctx) }); n != 0 {
		t.Errorf("a successful call allocates %v times, want 0", n)
	}
	if n := testing.AllocsPerRun(1000, func() { _, _ = soft(ctx) }); n != 0 {
		t.Errorf("a failed call allocates %v times, want 0", n)
	}
	counting := tick.NewBreaker(tick.BreakerPolicy{Failures: 1 << 30, Cooldown: breakerCooldown})
	bad := counting.Wrap(failure(errBoom))
	if n := testing.AllocsPerRun(1000, func() { _, _ = bad(ctx) }); n != 0 {
		t.Errorf("a counted failure allocates %v times, want 0", n)
	}
}

func TestBreakerRace(t *testing.T) {
	bubble(t, "mixed outcomes from many goroutines", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 3, Cooldown: time.Second})
		var wg sync.WaitGroup
		for i := range 64 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := range 20 {
					ctx, cancel := context.WithCancel(context.Background())
					switch (i + j) % 5 {
					case 0:
						_, _ = b.Wrap(value(1))(ctx)
					case 1:
						_, _ = b.Wrap(failure(errBoom))(ctx)
					case 2:
						func() {
							defer func() { _ = recover() }()
							_, _ = b.Wrap(panicking("kaput"))(ctx)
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
						_, _ = b.Wrap(untilCanceled)(ctx)
					}
					cancel()
					time.Sleep(time.Duration(i%7) * 100 * time.Millisecond)
				}
			}()
		}
		wg.Wait()
		// Whatever happened, the breaker still recovers.
		time.Sleep(time.Second)
		if _, err := b.Wrap(value(1))(context.Background()); err != nil {
			t.Fatalf("the breaker is stuck: %v", err)
		}
	})
}

func ExampleBreaker() {
	b := tick.NewBreaker(tick.BreakerPolicy{Failures: 2, Cooldown: time.Minute})
	flaky := b.Wrap(func(context.Context) (string, error) { return "", errors.New("unreachable") })

	for range 3 {
		_, err := flaky(context.Background())
		fmt.Println(errors.Is(err, tick.ErrBreakerOpen), err)
	}
	// Output:
	// false unreachable
	// false unreachable
	// true tick: task not started: tick: breaker open
}

func TestBreakerTrialThatSucceeds(t *testing.T) {
	bubble(t, "sets the count back to 0", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 2, Cooldown: time.Minute})
		for range 2 {
			_, _ = b.Wrap(failure(errBoom))(t.Context())
		}
		time.Sleep(time.Minute)
		_, err := b.Wrap(value(1))(t.Context())
		wantNil(t, err)
		_, _ = b.Wrap(failure(errBoom))(t.Context()) // one failure of two
		_, err = b.Wrap(value(1))(t.Context())
		wantNil(t, err)
	})
}

func TestBreakerTrialThatNeverRan(t *testing.T) {
	bubble(t, "leaves the next call as the only trial", func(t *testing.T) {
		b := tick.NewBreaker(tick.BreakerPolicy{Failures: 1, Cooldown: time.Minute})
		_, _ = b.Wrap(failure(errBoom))(t.Context())
		time.Sleep(time.Minute)
		_, err := b.Wrap(failure(tick.ErrNotStarted))(t.Context()) // never ran: neither
		wantIs(t, err, tick.ErrNotStarted)
		release := make(chan struct{})
		done := make(chan error)
		go func() {
			_, err := b.Wrap(func(context.Context) (int, error) { <-release; return 1, nil })(t.Context())
			done <- err
		}()
		synctest.Wait()
		_, err = b.Wrap(value(1))(t.Context())
		wantIs(t, err, tick.ErrBreakerOpen)
		close(release)
		wantNil(t, <-done)
	})
}
