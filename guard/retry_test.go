package guard_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/guard"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/pool"
)

// soon is the shortest wait that Retry accepts.
func soon() tick.Backoff { return tick.Backoff{Min: time.Microsecond, Max: time.Microsecond} }

func TestRetry(t *testing.T) {
	flaky := func(calls *int, failures int) func(context.Context) (int, error) {
		return func(context.Context) (int, error) {
			if *calls++; *calls <= failures {
				return 0, check.ErrBoom
			}
			return *calls, nil
		}
	}

	check.Bubble(t, "until it succeeds", func(t *testing.T) {
		calls := 0
		v, err := guard.Retry(guard.RetryPolicy{Attempts: 3, Backoff: soon()}, flaky(&calls, 2))(t.Context())
		if v != 3 || err != nil {
			t.Fatalf("got %d, %v", v, err)
		}
	})
	check.Bubble(t, "gives up after the attempts", func(t *testing.T) {
		calls := 0
		_, err := guard.Retry(guard.RetryPolicy{Attempts: 3, Backoff: soon()}, flaky(&calls, 9))(t.Context())
		check.Is(t, err, check.ErrBoom)
		if calls != 3 {
			t.Fatalf("called %d times", calls)
		}
	})
	check.Bubble(t, "only if RetryIf allows it", func(t *testing.T) {
		calls := 0
		policy := guard.RetryPolicy{Attempts: 3, Backoff: soon(), RetryIf: func(err error) bool { return !errors.Is(err, check.ErrBoom) }}
		if _, err := guard.Retry(policy, flaky(&calls, 9))(t.Context()); err != check.ErrBoom || calls != 1 {
			t.Fatalf("got %v after %d calls", err, calls)
		}
	})
	check.Bubble(t, "doubles the wait, with jitter, up to the maximum", func(t *testing.T) {
		for range 50 {
			var times []time.Time
			policy := guard.RetryPolicy{Attempts: 5, Backoff: tick.Backoff{Min: time.Second, Max: 3 * time.Second}}
			_, _ = guard.Retry(policy, func(context.Context) (int, error) {
				times = append(times, time.Now())
				return 0, check.ErrBoom
			})(t.Context())
			for i, want := range []time.Duration{time.Second, 2 * time.Second, 3 * time.Second, 3 * time.Second} {
				if got := times[i+1].Sub(times[i]); got < want/2 || got > want {
					t.Fatalf("wait %d was %v, want %v to %v", i, got, want/2, want)
				}
			}
		}
	})
	check.Bubble(t, "stops when the context ends", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		calls := 0
		start := time.Now()
		_, err := guard.Retry(guard.RetryPolicy{Attempts: 9, Backoff: tick.Backoff{Min: time.Hour}}, flaky(&calls, 9))(ctx)
		check.Is(t, err, context.DeadlineExceeded)
		check.Is(t, err, check.ErrBoom)
		check.Elapsed(t, start, time.Second)
	})
	check.Bubble(t, "never repeats a panic", func(t *testing.T) {
		calls := 0
		_, err := guard.Retry(guard.RetryPolicy{Attempts: 3, Backoff: soon()}, func(ctx context.Context) (int, error) {
			calls++
			return tick.Run(ctx, 1, func(context.Context, *tick.Group) (int, error) { panic("p") })
		})(t.Context())
		check.PanicError(t, err, "Run", "p")
		if calls != 1 {
			t.Fatalf("called %d times", calls)
		}
	})
	check.Bubble(t, "stacks with Timeout", func(t *testing.T) {
		start := time.Now()
		_, err := guard.Retry(guard.RetryPolicy{Attempts: 2, Backoff: soon()}, guard.Timeout(time.Second, check.UntilCanceled))(t.Context())
		check.Is(t, err, context.DeadlineExceeded)
		if d := time.Since(start); d < 2*time.Second || d > 2*time.Second+time.Microsecond {
			t.Fatalf("took %v, want two timeouts and a short wait", d)
		}
	})
	check.Panics(t, func() { guard.Retry(guard.RetryPolicy{}, check.Value(1)) })

	check.Bubble(t, "one attempt needs no backoff", func(t *testing.T) {
		v, err := guard.Retry(guard.RetryPolicy{Attempts: 1}, check.Value(1))(t.Context())
		if v != 1 || err != nil {
			t.Fatalf("got %d, %v", v, err)
		}
	})
	for _, b := range []tick.Backoff{{}, {Max: time.Second}, {Min: -1}, {Min: math.MinInt64}} {
		check.Panics(t, func() { guard.Retry(guard.RetryPolicy{Attempts: 2, Backoff: b}, check.Value(1)) })
	}
}

func TestBackoffBounds(t *testing.T) {
	waits := func(t *testing.T, b tick.Backoff) map[time.Duration]bool {
		seen := map[time.Duration]bool{}
		for range 50 {
			start := time.Now()
			_, err := guard.Retry(guard.RetryPolicy{Attempts: 2, Backoff: b}, check.Failure(check.ErrBoom))(t.Context())
			check.Is(t, err, check.ErrBoom)
			seen[time.Since(start)] = true
		}
		return seen
	}
	check.Bubble(t, "waits are random", func(t *testing.T) {
		if n := len(waits(t, tick.Backoff{Min: time.Second})); n < 10 {
			t.Fatalf("%d different waits in 50", n)
		}
	})
	check.Bubble(t, "a Max below Min holds", func(t *testing.T) {
		for d := range waits(t, tick.Backoff{Min: time.Hour, Max: time.Second}) {
			if d > time.Second {
				t.Fatalf("waited %v", d)
			}
		}
	})
}

func TestRetryErrorKeepsWhatItHides(t *testing.T) {
	// boom fails the first call, and gives every later one to next.
	boom := func(next func(context.Context) (int, error)) func(context.Context) (int, error) {
		calls := 0
		return func(ctx context.Context) (int, error) {
			if calls++; calls == 1 {
				return 0, check.ErrBoom
			}
			return next(ctx)
		}
	}
	check.Bubble(t, "a panic beside a task that never ran is reported", func(t *testing.T) {
		var panics atomic.Int64
		ctx := tick.WithHook(t.Context(), &tick.Hook{Panicked: func(context.Context, *tick.PanicError) { panics.Add(1) }})
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		defer check.Shutdown(t, p)
		_, err := p.Go(ctx, guard.Retry(guard.RetryPolicy{Attempts: 2, Backoff: soon()}, boom(func(context.Context) (int, error) {
			_, bug := tick.Run(context.Background(), 1, func(context.Context, *tick.Group) (int, error) { panic("bug") })
			return 0, errors.Join(tick.ErrNotStarted, bug)
		}))).Wait()
		check.PanicError(t, err, "Run", "bug")
		check.NotIs(t, err, tick.ErrNotStarted)
		if panics.Load() != 1 {
			t.Fatalf("%d reports, want 1", panics.Load())
		}
	})
	check.Bubble(t, "a cancel during the wait after a refusal", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		policy := guard.RetryPolicy{Attempts: 9, Backoff: tick.Backoff{Min: 2 * time.Second, Max: 2 * time.Second}}
		_, err := guard.Retry(policy, boom(func(context.Context) (int, error) { return 0, tick.ErrNotStarted }))(ctx)
		check.Is(t, err, context.DeadlineExceeded)
		check.NotIs(t, err, tick.ErrNotStarted)
	})
}

// Another call does not help if the user does not exist.
func ExampleRetryPolicy() {
	ctx := context.Background()
	errNotFound := errors.New("not found")
	calls := 0
	load := func(context.Context) (string, error) {
		calls++
		return "", errNotFound
	}

	canChange := func(err error) bool {
		return !errors.Is(err, errNotFound)
	}
	policy := guard.RetryPolicy{
		Attempts: 5,
		Backoff:  tick.Backoff{Min: 50 * time.Millisecond, Max: time.Second},
		RetryIf:  canChange,
	}

	_, err := guard.Retry(policy, load)(ctx)
	fmt.Println(err, "after", calls, "call")
	// Output: not found after 1 call
}

func ExampleTimeout() {
	ctx := context.Background()
	load := func(context.Context) (string, error) {
		return "loaded", nil
	}

	loadInTime := guard.Timeout(2*time.Second, load)

	answer, err := loadInTime(ctx)

	fmt.Println(answer, err)
	// Output: loaded <nil>
}

func ExampleRetry() {
	ctx := context.Background()
	calls := 0
	load := func(context.Context) (string, error) {
		if calls++; calls < 3 {
			return "", errors.New("busy")
		}
		return "loaded", nil
	}

	policy := guard.RetryPolicy{
		Attempts: 5,
		Backoff:  tick.Backoff{Min: 10 * time.Millisecond, Max: time.Second},
	}
	loadWithRetry := guard.Retry(policy, load)

	answer, err := loadWithRetry(ctx)

	fmt.Println(answer, err, "after", calls, "calls")
	// Output: loaded <nil> after 3 calls
}

type busyError struct {
	retryAfter time.Duration
}

func (busyError) Error() string {
	return "busy"
}

// The service says when to come back, as HTTP does with Retry-After.
func ExampleRetryPolicy_delay() {
	ctx := context.Background()
	calls := 0
	load := func(context.Context) (string, error) {
		if calls++; calls == 1 {
			return "", busyError{retryAfter: 5 * time.Millisecond}
		}
		return "loaded", nil
	}

	askedWait := func(_ int, err error) time.Duration {
		if busy, ok := errors.AsType[busyError](err); ok {
			return busy.retryAfter
		}
		return 0 // Backoff gives the wait
	}
	policy := guard.RetryPolicy{
		Attempts: 5,
		Backoff:  tick.Backoff{Min: 50 * time.Millisecond, Max: time.Second},
		Delay:    askedWait,
	}

	fmt.Println(guard.Retry(policy, load)(ctx))
	// Output: loaded <nil>
}
