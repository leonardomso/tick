package guard

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/leonardomso/tick/internal/core"
)

// Timeout returns a task that runs f with a context that ends after d. It waits
// until f returns, so f must watch its context. If f fails because of the
// timeout, the error matches [context.DeadlineExceeded], also if the context of
// the caller ends later.
//
// Timeout does not report a function that ignores its context, because that would
// cost a timer for each call. If the task around the call is canceled, its group
// reports that task: see Stuck of [tick.Hook].
//
// If d is 0 or below, f runs with a context that has already ended. So d can be
// computed, as in time.Until(deadline).
//
// Timeout panics if f is nil.
func Timeout[T any](d time.Duration, f func(context.Context) (T, error)) func(context.Context) (T, error) {
	core.CheckFunc("guard.Timeout", f == nil)
	return func(parent context.Context) (T, error) {
		deadline := time.Now().Add(d)
		ctx, cancel := context.WithDeadline(parent, deadline)
		defer cancel()
		val, err := f(ctx)
		if err == nil || !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return val, err
		}
		// If parent ends after d, that changes nothing. But if its deadline was
		// earlier, ctx has that one, and this is not our timeout.
		if ours, _ := ctx.Deadline(); ours.Equal(deadline) {
			if errors.Is(err, context.DeadlineExceeded) {
				return val, fmt.Errorf("tick: timed out after %v: %w", d, err)
			}
			return val, fmt.Errorf("tick: timed out after %v: %w: %w", d, context.DeadlineExceeded, err)
		}
		return val, err
	}
}
