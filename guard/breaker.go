package guard

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

// ErrBreakerOpen is in the error of a call that a [Breaker] refused because it
// is open. The call did not run, so the error also matches [tick.ErrNotStarted].
var ErrBreakerOpen = errors.New("tick: breaker open")

// errRefused is shared by all refused calls, so that refusing allocates nothing.
var errRefused = fmt.Errorf("%w: %w", tick.ErrNotStarted, ErrBreakerOpen)

// BreakerPolicy says when a [Breaker] opens and for how long.
type BreakerPolicy struct {
	// Failures is the number of failures in a row that open the breaker. It
	// must be at least 1.
	Failures int
	// Cooldown is how long the breaker stays open before it lets one trial
	// call pass. It must be above 0.
	Cooldown time.Duration
	// FailIf reports whether an error counts as a failure. If it is nil, every
	// error does. If it returns false, the call counts as a success, because
	// the service answered. A panic and a [tick.PanicError] always count.
	FailIf func(error) bool
}

type breakerState uint8

const (
	breakerClosed breakerState = iota // calls pass
	breakerOpen                       // calls are refused, until the cooldown ends
	breakerTrial                      // one trial call is running; the others are refused
)

type breakerOutcome uint8

const (
	breakerFailed    breakerOutcome = iota // the zero value, so that a panic or Goexit fails
	breakerSucceeded                       // the service answered
	breakerIgnored                         // no news: the context ended, or the work never ran
)

// Breaker stops calls to a service that keeps failing:
//
//  1. It starts closed, and calls pass.
//  2. After policy.Failures failures in a row it opens. It then refuses calls
//     and does not run them.
//  3. After policy.Cooldown it lets one trial call pass. A success closes the
//     breaker. A failure opens it for another cooldown.
//
// Wrap tasks with [Breaker.Wrap]. All tasks of one Breaker share its state,
// also if their result types differ.
//
// A Breaker is safe for concurrent use, and starts no goroutine and no timer.
// Create it with [NewBreaker], and do not copy it.
type Breaker struct {
	policy BreakerPolicy

	// calm is epoch+1 while the breaker is closed and counts no failure, and 0 at
	// other times. Calls then read it and nothing else, so many callers do not wait
	// for each other while the service is well. It changes only under mu. A change
	// of the state takes effect for such calls when calm changes.
	calm atomic.Uint64

	mu       sync.Mutex
	state    breakerState
	failures int       // in a row, while closed
	until    time.Time // end of the cooldown, while open
	// epoch changes with every state change. A result from a call that
	// started in an earlier epoch is stale, and is dropped.
	epoch uint64
}

// NewBreaker returns a closed breaker. It panics if policy.Failures is below 1
// or policy.Cooldown is not above 0.
func NewBreaker(policy BreakerPolicy) *Breaker {
	if policy.Failures < 1 {
		panic(fmt.Sprintf("tick: BreakerPolicy.Failures must be at least 1, got %d", policy.Failures))
	}
	if policy.Cooldown <= 0 {
		panic(fmt.Sprintf("tick: BreakerPolicy.Cooldown must be above 0, got %v", policy.Cooldown))
	}
	b := &Breaker{policy: policy}
	b.calm.Store(1)
	return b
}

// Wrap returns a task that calls f if the breaker lets it. If not, the task
// returns an error that matches [ErrBreakerOpen] and [tick.ErrNotStarted].
//
// # What counts
//
//   - A success sets the count of failures back to 0.
//   - An error is a failure if FailIf says so. This includes the end of a
//     deadline that f sets itself, for example with [Timeout].
//   - A panic, a [runtime.Goexit], and an error that contains a
//     [tick.PanicError] are always failures. Wrap does not change them.
//   - The end of the context of the caller does not count. An error that
//     matches [tick.ErrNotStarted] does not count either, for example from a
//     [RateLimiter] inside f. If such a call was the trial, the next call
//     becomes the trial.
//   - The result of a call does not count if the breaker opened or closed
//     after the call started.
func (b *Breaker) Wrap[T any](f func(context.Context) (T, error)) func(context.Context) (T, error) {
	return func(ctx context.Context) (val T, err error) {
		epoch, ok := b.admit()
		if !ok {
			return val, errRefused
		}
		// The deferred call settles even if f panics or exits its goroutine.
		// The outcome stays "failed" until f has returned and been judged,
		// so that a panic in FailIf cannot leave the trial slot taken either.
		outcome := breakerFailed
		defer func() { b.settle(epoch, outcome) }()
		val, err = f(ctx)
		outcome = b.judge(ctx, err)
		return val, err
	}
}

// judge decides what the result of a call says about the service.
func (b *Breaker) judge(ctx context.Context, err error) breakerOutcome {
	switch core.MeaningOf(ctx, err) {
	case core.Success:
		return breakerSucceeded
	case core.NewPanic:
		return breakerFailed
	case core.Echo, core.NeverRan:
		return breakerIgnored
	case core.Failure: // FailIf decides
	}
	if b.policy.FailIf == nil || b.policy.FailIf(err) {
		return breakerFailed
	}
	return breakerSucceeded
}

// admit reports whether a call may run, and the epoch it runs in.
func (b *Breaker) admit() (epoch uint64, ok bool) {
	done := trace.Order()
	if calm := b.calm.Load(); calm != 0 {
		b.traceCalm(done, calm-1, "Admit")
		return calm - 1, true
	}
	done()
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case breakerClosed:
		b.trace("Admit")
		return b.epoch, true
	case breakerOpen:
		if time.Now().Before(b.until) {
			break
		}
		b.state = breakerTrial
		b.epoch++
		b.trace("Trial")
		return b.epoch, true
	case breakerTrial: // refuse the others
	}
	b.trace("Refuse")
	return 0, false
}

// settle records the outcome of a call that ran in epoch.
func (b *Breaker) settle(epoch uint64, outcome breakerOutcome) {
	if outcome != breakerFailed && b.changesNothing(epoch, outcome) {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if epoch == b.epoch {
		b.count(outcome)
	}
	done := trace.Order()
	if b.state == breakerClosed && b.failures == 0 {
		b.calm.Store(b.epoch + 1)
	} else {
		b.calm.Store(0)
	}
	b.traceSettle(done, epoch, outcome)
}

// changesNothing reports whether a call that did not fail ran in the present epoch,
// and there is no count to set back. It does not need b.mu.
func (b *Breaker) changesNothing(epoch uint64, outcome breakerOutcome) bool {
	done := trace.Order()
	if b.calm.Load() != epoch+1 {
		done()
		return false
	}
	b.traceCalm(done, epoch, "Settle", outcome)
	return true
}

// count records the outcome of a call of this epoch. The caller holds b.mu.
func (b *Breaker) count(outcome breakerOutcome) {
	switch b.state {
	case breakerClosed:
		switch outcome {
		case breakerSucceeded:
			b.failures = 0
		case breakerFailed:
			b.failures++
			if b.failures >= b.policy.Failures {
				b.trip()
			}
		case breakerIgnored: // the count stays
		}
	case breakerOpen: // no call runs in this epoch
	case breakerTrial:
		b.epoch++
		switch outcome {
		case breakerSucceeded:
			b.state, b.failures = breakerClosed, 0
		case breakerFailed:
			b.trip()
		case breakerIgnored:
			// The cooldown has long ended, so the next call is the trial.
			b.state = breakerOpen
		}
	}
}

// trip opens the breaker. The caller holds b.mu.
func (b *Breaker) trip() {
	b.state = breakerOpen
	b.until = time.Now().Add(b.policy.Cooldown)
	b.epoch++
}
