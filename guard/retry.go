package guard

import (
	"context"
	"errors"
	"fmt"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/core"
)

// RetryPolicy says when [Retry] calls a task again.
type RetryPolicy struct {
	// Attempts is the largest number of calls, including the first. It must be
	// at least 1.
	Attempts int
	// Backoff is the wait between calls.
	Backoff tick.Backoff
	// RetryIf reports whether an error is worth another call. If it is nil,
	// every error is. If f contains a [Breaker], return false for
	// [ErrBreakerOpen]. If not, Retry uses its attempts on calls that the
	// breaker refuses.
	RetryIf func(error) bool
}

// Retry returns a task that calls f until it succeeds, as policy allows. It
// stops when its context ends, and it never repeats a panic. It returns the
// error of the last call. That error matches [tick.ErrNotStarted] only if none
// of the calls ran.
//
// Retry panics if policy.Attempts is below 1, or if f is nil.
func Retry[T any](policy RetryPolicy, f func(context.Context) (T, error)) func(context.Context) (T, error) {
	core.CheckFunc("guard.Retry", f == nil)
	if policy.Attempts < 1 {
		panic(fmt.Sprintf("tick: RetryPolicy.Attempts must be at least 1, got %d", policy.Attempts))
	}
	return func(ctx context.Context) (T, error) {
		ran := false // an attempt got further than a refusal
		for n := 1; ; n++ {
			val, err := f(ctx)
			if err == nil {
				return val, nil
			}
			ran = ran || !errors.Is(err, tick.ErrNotStarted)
			_, panicked := core.AsPanic(err)
			if panicked || policy.RetryIf != nil && !policy.RetryIf(err) {
				return val, core.MarkRan(ran, err)
			}
			if n == policy.Attempts {
				if n > 1 {
					err = fmt.Errorf("tick: gave up after %d attempts: %w", n, err)
				}
				return val, core.MarkRan(ran, err)
			}
			if !core.Sleep(ctx, core.Delay(policy.Backoff, n)) {
				err = fmt.Errorf("tick: retry stopped after %d attempts: %w: %w", n, core.Canceled(ctx), err)
				return val, core.MarkRan(ran, err)
			}
		}
	}
}
