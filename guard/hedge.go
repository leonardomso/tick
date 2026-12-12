package guard

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/leonardomso/tick/internal/contest"
	"github.com/leonardomso/tick/internal/trace"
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
// Hedge panics if attempts is below 1 or delay is below 0.
func Hedge[T any](delay time.Duration, attempts int, f func(context.Context) (T, error)) func(context.Context) (T, error) {
	if attempts < 1 {
		panic(fmt.Sprintf("tick: Hedge attempts must be at least 1, got %d", attempts))
	}
	if delay < 0 {
		panic(fmt.Sprintf("tick: Hedge delay must not be negative, got %v", delay))
	}
	return func(ctx context.Context) (T, error) {
		h := &hedge[T]{f: f, delay: delay, attempts: attempts}
		h.contest.Open(ctx, "Hedge")
		returned := false
		defer func() {
			if returned {
				return
			}
			// The first copy ended this goroutine with runtime.Goexit, so a
			// panic of another copy has no other way out.
			h.stop()
			h.contest.ReportFatal()
		}()
		if !h.copy(0) {
			h.contest.Skip(0)
		}
		<-h.contest.Over() // a success, a panic, no copy left, or the parent ended
		h.stop()
		returned = true
		return h.contest.Result()
	}
}

// hedge is a contest in which a timer starts the next copy.
type hedge[T any] struct {
	contest  contest.Contest[T]
	f        func(context.Context) (T, error)
	delay    time.Duration
	attempts int

	mu     sync.Mutex
	timer  *time.Timer    // the last one
	timers sync.WaitGroup // timers that can still fire, or run a copy
}

// copy runs copy i. It reports false if the contest ended first.
func (h *hedge[T]) copy(i int) bool {
	if !h.contest.Begin() {
		return false
	}
	if i+1 < h.attempts {
		h.arm(i + 1)
	}
	defer h.contest.CloseIfIdle()
	f := h.f
	if trace.On { // copy i+1 can call f first, so the test cannot count the calls
		f = func(ctx context.Context) (T, error) { return h.f(context.WithValue(ctx, copyKey{}, i)) }
	}
	h.contest.Run(i, f)
	return true
}

// copyKey is the key of the number of a copy in its context, if trace.On.
type copyKey struct{}

// arm starts the timer for copy i. The caller is the goroutine of Hedge or of a
// timer that is itself counted, so Add cannot race with Wait.
func (h *hedge[T]) arm(i int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.contest.IsOver() { // stop may have run, and would miss this timer
		if trace.On {
			trace.Step(h, "ArmSkip", nil, i-1)
		}
		return
	}
	if trace.On { // before the timer exists, because copy i can be faster
		trace.Step(h, "ArmSet", nil, i-1)
	}
	h.timers.Add(1)
	h.timer = time.AfterFunc(h.delay, func() {
		defer func() {
			if trace.On {
				trace.Step(h, "Done", nil, i)
			}
			h.timers.Done()
		}()
		h.copy(i)
	})
}

// stop cancels the copies and waits for them. It may be called twice.
func (h *hedge[T]) stop() {
	h.mu.Lock()
	if trace.On {
		trace.Step(h, "StopLock", nil)
	}
	h.contest.Cancel() // under the lock, so that arm sees it
	if h.timer != nil && h.timer.Stop() {
		h.timers.Done() // the timer will not run, and cannot do this itself
	}
	if trace.On {
		trace.Step(h, "StopTimer", nil)
	}
	h.mu.Unlock()
	h.timers.Wait()
}
