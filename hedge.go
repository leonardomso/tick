package tick

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// Hedge returns a task that calls f, and each time delay passes without a
// result starts one more copy of the call, up to attempts calls in all,
// counting the first. It cuts the wait for a slow call, at the price of extra
// load. The first success wins and cancels the other copies, and Hedge waits
// for them to end.
//
// f has to be safe to repeat, and safe to run more than once at the same time:
// copies may all start before any of them is canceled. Do not hedge a call
// that has side effects, unless a repeat of it is harmless.
//
// A failure starts no new copy, because that is what [Retry] is for. While
// other copies run, Hedge waits for them, and the copies it has yet to start
// still start on time. When no copy is left, it returns all the errors joined
// with [errors.Join], in the order in which the copies started. If ctx ends
// first, the result matches ctx.Err() and [context.Cause], and also
// [ErrNotStarted] if f was never called. The same holds if f is a wrapper that
// refused every copy, such as that of a [RateLimiter].
//
// A panic before a success cancels the other copies at once and is the error.
// A panic after that goes to [Hook.Panicked]. The copies are named Hedge[0],
// Hedge[1] and so on in panics; the [Hook] sees Hedge.
//
// A call that answers before delay starts no goroutine: the first copy runs on
// the goroutine of the caller, and only a timer waits for the delay. If that
// copy calls [runtime.Goexit], it therefore ends the caller too, after the other
// copies have ended.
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
		h.open(ctx, "Hedge")
		returned := false
		defer func() {
			if returned {
				return
			}
			// The first copy ended this goroutine with runtime.Goexit, so a
			// panic of another copy has no other way out.
			h.stop()
			h.hook.reportAll(ctx, h.fatal)
		}()
		if !h.copy(0) {
			h.skip(0)
		}
		<-h.ctx.Done() // a success, a panic, no copy left, or the parent ended
		h.stop()
		returned = true
		return h.result()
	}
}

// hedge is a contest in which a timer starts the next copy.
type hedge[T any] struct {
	contest[T]
	f        func(context.Context) (T, error)
	delay    time.Duration
	attempts int

	timer  *time.Timer    // the last one; guarded by contest.mu
	timers sync.WaitGroup // timers that can still fire, or run a copy
}

// copy runs copy i. It reports false if the contest ended first.
func (h *hedge[T]) copy(i int) bool {
	if !h.begin() {
		return false
	}
	if i+1 < h.attempts {
		h.arm(i + 1)
	}
	defer h.closeIfIdle()
	h.run(i, h.f)
	return true
}

// arm starts the timer for copy i. The caller is the goroutine of Hedge or of a
// timer that is itself counted, so Add cannot race with Wait.
func (h *hedge[T]) arm(i int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.ctx.Err() != nil { // stop may have run, and would miss this timer
		return
	}
	h.timers.Add(1)
	h.timer = time.AfterFunc(h.delay, func() {
		defer h.timers.Done()
		h.copy(i)
	})
}

// closeIfIdle ends the contest if every copy that started has failed.
func (h *hedge[T]) closeIfIdle() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.running == 0 && !h.closed {
		h.close()
	}
}

// stop cancels the copies and waits for them. It may be called twice.
func (h *hedge[T]) stop() {
	h.mu.Lock()
	h.cancel() // under the lock, so that arm sees it
	if h.timer != nil && h.timer.Stop() {
		h.timers.Done() // the timer will not run, and cannot do this itself
	}
	h.mu.Unlock()
	h.timers.Wait()
}
