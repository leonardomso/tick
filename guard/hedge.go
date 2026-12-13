package guard

import (
	"context"
	"fmt"
	"time"

	"github.com/leonardomso/tick/internal/contest"
	"github.com/leonardomso/tick/internal/core"
)

// Hedge returns a task that calls f. Each time that delay passes without a
// result, it starts one more copy of the call. attempts is the largest number
// of calls, with the first one. Hedge makes the wait for a slow call shorter,
// and it costs extra calls. The first success wins. It cancels the other
// copies, and Hedge waits for them to end.
//
// It must be safe to repeat f, and to run several copies at the same time. Do
// not hedge a call that has side effects, unless a repeat does no harm.
//
// # Failures
//
// A failure starts no new copy, because that is the job of [Retry]. While other
// copies run, Hedge waits for them, and the later copies still start on time.
// When no copy is left, Hedge returns all the errors. They are in the order in
// which the copies started, joined with [errors.Join].
//
// If ctx ends first, the result matches ctx.Err() and [context.Cause]. It also
// matches [tick.ErrNotStarted] if f was never called. The same is true if f is
// a wrapper that refused every copy, such as that of a [RateLimiter].
//
// A panic before a success cancels the other copies at once, and Hedge returns
// it. A panic after a success goes to the Panicked function of the [tick.Hook].
// In panics the copies have the names Hedge[0], Hedge[1] and so on. The hook
// sees Hedge.
//
// # Goroutines
//
// The first copy runs on the goroutine of the caller. So a call that answers
// before delay starts no goroutine. It also means that [runtime.Goexit] in that
// copy ends the caller, after the other copies have ended.
//
// # Copies that ignore their cancel
//
// Stuck of the [tick.Hook] gets the name Hedge for each copy that still runs a long
// time after its cancel. But the first copy has the goroutine of the caller, so Hedge
// cannot watch it all the time. If it ignores its cancel, the time starts when another
// copy ends, or when the next copy would have started. If no copy ends, the group
// around the call reports its own task.
//
// Hedge panics if attempts is below 1, if delay is below 0, or if f is nil. It also
// panics if delay is above 0 and below 1us, because such a number has no unit.
func Hedge[T any](delay time.Duration, attempts int, f func(context.Context) (T, error)) func(context.Context) (T, error) {
	core.CheckFunc("guard.Hedge", f == nil)
	if attempts < 1 {
		panic(fmt.Sprintf("tick: Hedge attempts must be at least 1, got %d", attempts))
	}
	if delay < 0 {
		panic(fmt.Sprintf("tick: Hedge delay must not be negative, got %v", delay))
	}
	core.CheckTime("the delay of Hedge", delay)
	repeat := &contest.Repeat[T]{F: f, Delay: delay, Attempts: attempts}
	return func(ctx context.Context) (T, error) {
		c := contest.Open[T](ctx, "Hedge")
		defer c.Close() // for a first copy that ends this goroutine with runtime.Goexit
		c.Run(repeat)
		return c.Result()
	}
}
