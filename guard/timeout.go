package guard

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Timeout returns a task that runs f with a context that ends after d. It waits
// until f returns, so f must watch its context. If f fails because of the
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
