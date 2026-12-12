package tick

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"time"
)

// Timeout returns a task that runs f with a context that ends after d. It
// waits for f to return, so f must watch its context. If f fails because of the
// timeout, the error matches [context.DeadlineExceeded].
func Timeout[T any](d time.Duration, f func(context.Context) (T, error)) func(context.Context) (T, error) {
	return func(parent context.Context) (T, error) {
		ctx, cancel := context.WithTimeout(parent, d)
		defer cancel()
		val, err := f(ctx)
		if err != nil && parent.Err() == nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
			if errors.Is(err, context.DeadlineExceeded) {
				return val, fmt.Errorf("tick: timed out after %v: %w", d, err)
			}
			return val, fmt.Errorf("tick: timed out after %v: %w: %w", d, context.DeadlineExceeded, err)
		}
		return val, err
	}
}

// Backoff is the wait between two attempts. It starts at Min and doubles each
// time, up to Max. Each wait is then shortened by a random part of up to one
// half, so that many callers do not retry at the same moment.
type Backoff struct {
	Min time.Duration // 0 means no wait
	Max time.Duration // 0 means no maximum
}

// delay returns the wait after the nth failure, counted from 1.
func (b Backoff) delay(n int) time.Duration {
	if b.Min <= 0 {
		return 0
	}
	highest := b.Max
	if highest <= 0 {
		highest = math.MaxInt64
	}
	d := min(b.Min, highest)
	for range n - 1 {
		if d > highest/2 {
			d = highest
			break
		}
		d *= 2
	}
	return d - rand.N(d/2+1)
}

// sleep waits for d, and reports false if ctx ended.
func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// RetryPolicy says when [Retry] calls a task again.
type RetryPolicy struct {
	// Attempts is the largest number of calls, including the first. It must be
	// at least 1.
	Attempts int
	// Backoff is the wait between calls.
	Backoff Backoff
	// RetryIf reports whether an error is worth another call. If it is nil,
	// every error is. Exclude [ErrBreakerOpen] here if f contains a [Breaker],
	// or the attempts are spent on calls that it refuses.
	RetryIf func(error) bool
}

// Retry returns a task that calls f until it succeeds, as policy allows. It
// stops when its context ends, and never retries a panic. The error is that of
// the last call, but matches [ErrNotStarted] only if every call was refused.
// Retry panics if policy.Attempts is below 1.
func Retry[T any](policy RetryPolicy, f func(context.Context) (T, error)) func(context.Context) (T, error) {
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
			ran = ran || !errors.Is(err, ErrNotStarted)
			_, panicked := asPanic(err)
			if panicked || policy.RetryIf != nil && !policy.RetryIf(err) {
				return val, markRan(ran, err)
			}
			if n == policy.Attempts {
				if n > 1 {
					err = fmt.Errorf("tick: gave up after %d attempts: %w", n, err)
				}
				return val, markRan(ran, err)
			}
			if !sleep(ctx, policy.Backoff.delay(n)) {
				err = fmt.Errorf("tick: retry stopped after %d attempts: %w: %w", n, canceled(ctx), err)
				return val, markRan(ran, err)
			}
		}
	}
}
