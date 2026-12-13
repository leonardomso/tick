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
	// call pass. It must be at least 1us.
	Cooldown time.Duration
	// Successes is the number of trial calls in a row that must succeed before the
	// breaker closes. They run one after the other, without a cooldown between them. 0
	// means 1.
	Successes int
	// OnChange is called after each change of the state, for logs and metrics. The calls
	// come one at a time and in order, on the goroutine of a call of the breaker. That
	// one waits for OnChange, so OnChange must not block. It can use the breaker. A panic
	// in it goes to Panicked of the [tick.Hook], or to the log, and has no other effect.
	OnChange func(from, to BreakerState)
	// FailIf reports whether an error counts as a failure. If it is nil, every
	// error does. If it returns false, the call counts as a success, because
	// the service answered. A panic and a [tick.PanicError] always count.
	FailIf func(error) bool
}

// BreakerState says what a [Breaker] does with calls. Its method String returns "closed",
// "open" or "trial".
type BreakerState uint8

const (
	// BreakerClosed means that calls pass.
	BreakerClosed BreakerState = iota
	// BreakerOpen means that calls are refused. After the cooldown, the next call is a
	// trial.
	BreakerOpen
	// BreakerTrial means that calls pass one at a time, to see if the service is well
	// again. The others are refused.
	BreakerTrial
)

// String returns "closed", "open" or "trial".
func (s BreakerState) String() string {
	switch s {
	case BreakerClosed:
		return "closed"
	case BreakerOpen:
		return "open"
	case BreakerTrial:
		return "trial"
	}
	return fmt.Sprintf("BreakerState(%d)", uint8(s))
}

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
//     breaker, or policy.Successes of them. A failure opens it for another cooldown.
//
// Wrap tasks with [Breaker.Wrap]. All tasks of one Breaker share its state,
// also if their result types differ. If the work is not one function, use
// [Breaker.Allow].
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
	state    BreakerState
	failures int       // in a row, while closed
	wins     int       // trials in a row that succeeded, while in trial
	busy     bool      // a trial runs, while in trial
	loose    bool      // that trial came from Allow, so it can end without a word
	until    time.Time // end of the cooldown, while open. The last moment of a loose trial
	// epoch changes with every state change. A result from a call that
	// started in an earlier epoch is stale, and is dropped.
	epoch uint64

	changes []breakerChange // that OnChange does not know yet
	telling bool            // a goroutine calls OnChange
}

// breakerChange is one change of the state.
type breakerChange struct{ from, to BreakerState }

// NewBreaker returns a closed breaker. It panics if policy.Failures is below 1,
// policy.Cooldown is below 1us, or policy.Successes is below 0.
func NewBreaker(policy BreakerPolicy) *Breaker {
	if policy.Failures < 1 {
		panic(fmt.Sprintf("tick: BreakerPolicy.Failures must be at least 1, got %d", policy.Failures))
	}
	if policy.Cooldown <= 0 {
		panic(fmt.Sprintf("tick: BreakerPolicy.Cooldown must be above 0, got %v", policy.Cooldown))
	}
	core.CheckTime("BreakerPolicy.Cooldown", policy.Cooldown)
	if policy.Successes < 0 {
		panic(fmt.Sprintf("tick: BreakerPolicy.Successes must be at least 0, got %d", policy.Successes))
	}
	b := &Breaker{policy: policy}
	b.calm.Store(1)
	return b
}

// State returns the state of the breaker now, for a health check or a metric. A breaker
// stays open after its cooldown until the next call comes. Do not use State to decide if
// a call may run, because the answer can be old at once. Use [Breaker.Wrap] or
// [Breaker.Allow].
func (b *Breaker) State() BreakerState {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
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
//
// Wrap panics if f is nil.
func (b *Breaker) Wrap[T any](f func(context.Context) (T, error)) func(context.Context) (T, error) {
	core.CheckFunc("guard.Breaker.Wrap", f == nil)
	return func(ctx context.Context) (val T, err error) {
		epoch, ok := b.admit(ctx, false)
		if !ok {
			return val, errRefused
		}
		// The deferred call settles even if f panics or exits its goroutine.
		// The outcome stays "failed" until f has returned and been judged,
		// so that a panic in FailIf cannot leave the trial slot taken either.
		outcome := breakerFailed
		defer func() { b.settle(ctx, epoch, outcome) }()
		val, err = f(ctx)
		outcome = b.judge(ctx, err)
		return val, err
	}
}

// BreakerCall is a call that [Breaker.Allow] let pass.
type BreakerCall struct {
	breaker  *Breaker
	ctx      context.Context //nolint:containedctx // Record needs it to know whose fault an error is
	epoch    uint64
	recorded atomic.Bool
}

// Allow asks the breaker if a call may run. Use it if the work is not one function, such as
// for a middleware or a stream. For a function, use [Breaker.Wrap], which cannot forget the
// result.
//
// If the call may run, do the work, and then call [BreakerCall.Record] once, also after a
// panic. If not, the error matches [ErrBreakerOpen] and [tick.ErrNotStarted], and the
// BreakerCall is nil. ctx is the context of the work.
//
// If a trial gets no result within policy.Cooldown, the breaker stops waiting for it. The
// next call is then the trial, and a late result of the first one does not count.
func (b *Breaker) Allow(ctx context.Context) (*BreakerCall, error) {
	epoch, ok := b.admit(ctx, true)
	if !ok {
		return nil, errRefused
	}
	return &BreakerCall{breaker: b, ctx: ctx, epoch: epoch}, nil
}

// Record tells the breaker how the work ended. What counts is the same as for
// [Breaker.Wrap], also the end of the context that [Breaker.Allow] got. Only the first call
// of Record counts.
func (c *BreakerCall) Record(err error) {
	if !c.recorded.CompareAndSwap(false, true) {
		return
	}
	outcome := breakerFailed // also if FailIf panics
	defer func() { c.breaker.settle(c.ctx, c.epoch, outcome) }()
	outcome = c.breaker.judge(c.ctx, err)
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

// admit reports whether a call may run, and the epoch it runs in. loose says that the
// call can end without a settle.
func (b *Breaker) admit(ctx context.Context, loose bool) (epoch uint64, ok bool) {
	done := trace.Order()
	if calm := b.calm.Load(); calm != 0 {
		b.traceCalm(done, calm-1, "Admit", 0, 0)
		return calm - 1, true
	}
	done()
	epoch, ok = b.admitSlowly(loose)
	b.tell(ctx)
	return epoch, ok
}

// admitSlowly is admit for a breaker that is not calm.
func (b *Breaker) admitSlowly(loose bool) (epoch uint64, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case BreakerClosed:
		b.trace("Admit")
		return b.epoch, true
	case BreakerOpen:
		if time.Now().Before(b.until) {
			b.trace("Refuse")
			return 0, false
		}
	case BreakerTrial:
		if b.busy && (!b.loose || time.Now().Before(b.until)) {
			b.trace("Refuse")
			return 0, false
		}
	}
	b.change(BreakerTrial)
	b.busy, b.loose = true, loose
	if loose {
		b.until = time.Now().Add(b.policy.Cooldown)
	}
	b.epoch++
	b.trace("Trial", loose)
	return b.epoch, true
}

// settle records the outcome of a call that ran in epoch.
func (b *Breaker) settle(ctx context.Context, epoch uint64, outcome breakerOutcome) {
	if outcome != breakerFailed {
		done := trace.Order()
		if calm := b.calm.Load(); calm != 0 { // there is no count to set back, and no trial
			b.traceCalm(done, calm-1, "Settle", epoch, outcome)
			return
		}
		done()
	}
	b.settleSlowly(epoch, outcome)
	b.tell(ctx)
}

// settleSlowly is settle for a breaker that is not calm, or that does not stay so.
func (b *Breaker) settleSlowly(epoch uint64, outcome breakerOutcome) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if epoch == b.epoch {
		b.count(outcome)
	}
	done := trace.Order()
	if b.state == BreakerClosed && b.failures == 0 {
		b.calm.Store(b.epoch + 1)
	} else {
		b.calm.Store(0)
	}
	b.traceSettle(done, epoch, outcome)
}

// count records the outcome of a call of this epoch. The caller holds b.mu.
func (b *Breaker) count(outcome breakerOutcome) {
	switch b.state {
	case BreakerClosed:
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
	case BreakerOpen: // no call runs in this epoch
	case BreakerTrial:
		b.epoch++
		b.busy, b.loose = false, false
		switch outcome {
		case breakerSucceeded:
			b.wins++
			if b.wins >= b.policy.Successes {
				b.change(BreakerClosed)
				b.failures = 0
			}
		case breakerFailed:
			b.trip()
		case breakerIgnored: // the next call is the trial
		}
	}
}

// trip opens the breaker. The caller holds b.mu.
func (b *Breaker) trip() {
	b.change(BreakerOpen)
	b.until = time.Now().Add(b.policy.Cooldown)
	b.epoch++
}

// change sets the state. The caller holds b.mu, and calls tell after it has released it.
func (b *Breaker) change(to BreakerState) {
	if b.state == to {
		return
	}
	if b.policy.OnChange != nil {
		b.changes = append(b.changes, breakerChange{b.state, to})
	}
	b.state, b.wins = to, 0
}

// tell calls OnChange for each change that it does not know yet. If another goroutine does
// that already, it also takes the new ones, so that they come in order. ctx is that of a
// call of the breaker.
func (b *Breaker) tell(ctx context.Context) {
	if b.policy.OnChange == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.telling {
		return
	}
	b.telling = true
	defer func() { b.telling, b.changes = false, nil }() // deferred, since OnChange may call runtime.Goexit
	b.tellAll(ctx)
}

// tellAll calls OnChange until it knows all changes. The caller holds b.mu.
func (b *Breaker) tellAll(ctx context.Context) {
	defer func() {
		if len(b.changes) > 0 { // OnChange called runtime.Goexit
			b.tellAll(ctx)
		}
	}()
	for len(b.changes) > 0 {
		c := b.changes[0]
		b.changes = b.changes[1:]
		b.tellOne(ctx, c)
	}
}

// tellOne calls OnChange without the lock. The caller holds b.mu.
func (b *Breaker) tellOne(ctx context.Context, c breakerChange) {
	b.mu.Unlock()
	returned := false
	defer func() {
		if !returned {
			if v := recover(); v != nil {
				core.ReportAll(ctx, core.HookFrom(ctx), core.Unreturned("BreakerPolicy.OnChange", v))
			}
		}
		b.mu.Lock()
	}()
	b.policy.OnChange(c.from, c.to)
	returned = true
}
