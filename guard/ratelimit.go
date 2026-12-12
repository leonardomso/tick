package guard

import (
	"context"
	"fmt"
	"math"
	"math/bits"
	"sync"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

// RateLimiter allows count starts in each per, spread evenly. After a quiet
// time it allows up to burst starts at once. Create it with [NewRateLimiter].
//
// All callers of Wait and all tasks that one limiter wraps share its turns. It
// starts no goroutine, so it needs no shutdown.
type RateLimiter struct {
	count  uint64 // starts in each period
	per    uint64 // length of a period, in nanoseconds
	credit uint64 // burst - 1: how many slots a start may be ahead of its time
	origin time.Time

	mu sync.Mutex
	// The slot after the last start is at base + n*per/count, in nanoseconds
	// since origin. Keeping n below count and moving base by a whole period
	// whenever n reaches count makes every slot exact: a rounded interval
	// would drift. If the new base does not fit, n grows instead.
	base int64
	n    uint64
	// Callers that have to wait, in the order of their arrival.
	head, tail *waiter
	waiting    uint64
}

// waiter is a caller that waits for its turn. Only the first one in the queue
// holds a timer, the others wait to move up.
type waiter struct {
	wake       chan struct{} // receives once, when the waiter becomes the first
	prev, next *waiter
}

// NewRateLimiter returns a limiter that allows count starts in each per. After
// a quiet time it allows up to burst starts at once. A burst of 1 spreads the
// starts evenly. It panics if count, per or burst is below 1.
//
// A burst comes on top of the rate. So at most count + burst - 1 calls start in
// one period. If a service counts the calls in each period, choose count and
// burst so that this sum is within its quota.
func NewRateLimiter(count int, per time.Duration, burst int) *RateLimiter {
	if count < 1 {
		panic(fmt.Sprintf("tick: rate limiter count must be at least 1, got %d", count))
	}
	if per < 1 {
		panic(fmt.Sprintf("tick: rate limiter period must be at least 1ns, got %v", per))
	}
	if burst < 1 {
		panic(fmt.Sprintf("tick: rate limiter burst must be at least 1, got %d", burst))
	}
	return &RateLimiter{
		count:  uint64(count),
		per:    uint64(per),
		credit: uint64(burst - 1),
		origin: time.Now(),
	}
}

// Wait blocks until the caller may start. Callers get their turns in the order
// in which they arrived.
//
// If the deadline of ctx comes before the turn of the caller, Wait fails at
// once and takes no turn. The error then matches [context.DeadlineExceeded]. If
// the caller is canceled while it waits, it gives its turn back, and the
// callers behind it move up.
//
// The errors of Wait match [tick.ErrNotStarted]. If ctx has ended, they also
// match its error and its cause.
func (r *RateLimiter) Wait(ctx context.Context) error {
	if ctx.Err() != nil {
		return limiterCanceled(ctx)
	}
	r.mu.Lock()
	now := int64(time.Since(r.origin))
	// The path with no waiting must not allocate.
	if r.head == nil && r.ready(now) {
		r.take(now)
		r.trace("Pass", now, nil)
		r.mu.Unlock()
		return nil
	}
	if dl, ok := ctx.Deadline(); ok {
		turn := max(now, r.turn(now, r.waiting))
		if turn >= int64(dl.Sub(r.origin)) {
			r.trace("Refuse", now, nil)
			r.mu.Unlock()
			return fmt.Errorf("%w: rate limiter: the turn is in %v, after the deadline: %w",
				tick.ErrNotStarted, time.Duration(turn-now), context.DeadlineExceeded)
		}
	}
	w := &waiter{wake: make(chan struct{}, 1)}
	r.push(w)
	first := r.head == w
	r.trace("Push", now, w)
	r.mu.Unlock()

	if !first {
		select {
		case <-w.wake:
		case <-ctx.Done():
			r.leave(w)
			return limiterCanceled(ctx)
		}
	}
	return r.lead(ctx, w)
}

// lead waits for the turn of w, which is the first in the queue.
func (r *RateLimiter) lead(ctx context.Context, w *waiter) error {
	for {
		r.mu.Lock()
		if ctx.Err() != nil {
			r.remove(w)
			r.trace("GiveUp", -1, w)
			r.mu.Unlock()
			return limiterCanceled(ctx)
		}
		now := int64(time.Since(r.origin))
		if r.ready(now) {
			r.take(now)
			r.remove(w)
			r.trace("Start", now, w)
			r.mu.Unlock()
			return nil
		}
		d := time.Duration(r.turn(now, 0) - now)
		r.trace("Sleep", now, w)
		r.mu.Unlock()

		timer := time.NewTimer(d)
		select {
		case <-timer.C:
		case <-ctx.Done():
		}
		timer.Stop()
	}
}

// Wrap returns a task that waits for a turn of r and then calls f. If the wait
// fails, the task returns the error of Wait and does not call f.
//
// Put [Retry] and [Hedge] around the limiter, not inside it. Then each attempt
// and each copy takes a turn. In the other order, the extra calls go over the
// limit.
func (r *RateLimiter) Wrap[T any](f func(context.Context) (T, error)) func(context.Context) (T, error) {
	return func(ctx context.Context) (T, error) {
		if err := r.Wait(ctx); err != nil {
			var zero T
			return zero, err
		}
		return f(ctx)
	}
}

func limiterCanceled(ctx context.Context) error {
	return fmt.Errorf("%w: rate limiter: %w", tick.ErrNotStarted, core.Canceled(ctx))
}

// ready reports whether a start may happen at now. The caller holds r.mu.
func (r *RateLimiter) ready(now int64) bool {
	return r.turn(now, 0) <= now
}

// turn returns the time at which a caller may start if ahead others start
// before it. The caller holds r.mu.
func (r *RateLimiter) turn(now int64, ahead uint64) int64 {
	base, n := r.slot(now)
	base, n = r.advance(base, n, ahead)
	return r.at(base, n, -int64(r.credit)) //nolint:gosec // burst is an int, so credit fits
}

// take records a start at now. The caller holds r.mu.
func (r *RateLimiter) take(now int64) {
	base, n := r.slot(now)
	r.base, r.n = r.advance(base, n, 1)
}

// slot returns the next slot as base and n. After a quiet time that is now, and
// the credit of the burst starts from there.
func (r *RateLimiter) slot(now int64) (base int64, n uint64) {
	if r.at(r.base, r.n, 0) < now {
		return now, 0
	}
	return r.base, r.n
}

// advance moves the slot by k starts. If base + a period does not fit in 63
// bits, it only counts them in n. A rounded base would be too early, and would
// allow more starts than the burst.
func (r *RateLimiter) advance(base int64, n, k uint64) (newBase int64, newN uint64) {
	n += k // both count callers, so the sum fits
	periods, rest := n/r.count, n%r.count
	hi, lo := bits.Mul64(periods, r.per)
	if hi != 0 || lo > math.MaxInt64-uint64(base) { //nolint:gosec // base is a time since origin, so not negative
		return base, n
	}
	return base + int64(lo), rest //nolint:gosec // the sum fits, see above
}

// at returns the time of slot n + shift, counted from base, rounded down. It
// saturates instead of overflowing.
func (r *RateLimiter) at(base int64, n uint64, shift int64) int64 {
	if shift < 0 {
		// Both are below 2^63, so the difference fits.
		s := int64(n) - int64(uint64(-shift)) //nolint:gosec // see above
		if s >= 0 {
			return core.AddSaturated(base, r.span(uint64(s), false))
		}
		return core.AddSaturated(base, -r.span(uint64(-s), true))
	}
	return core.AddSaturated(base, r.span(n, false))
}

// span returns slots*per/count, rounded down or up, and at most MaxInt64.
func (r *RateLimiter) span(slots uint64, up bool) int64 {
	hi, lo := bits.Mul64(slots, r.per)
	if hi >= r.count { // the quotient does not fit in 64 bits
		return math.MaxInt64
	}
	q, rem := bits.Div64(hi, lo, r.count)
	if up && rem != 0 {
		q++
	}
	if q > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(q)
}

// push adds w to the end of the queue. The caller holds r.mu.
func (r *RateLimiter) push(w *waiter) {
	w.prev = r.tail
	if r.tail != nil {
		r.tail.next = w
	} else {
		r.head = w
	}
	r.tail = w
	r.waiting++
}

// remove takes w out of the queue, and wakes the next one if w was the first.
// The caller holds r.mu.
func (r *RateLimiter) remove(w *waiter) {
	if w.prev != nil {
		w.prev.next = w.next
	} else {
		r.head = w.next
		if w.next != nil {
			w.next.wake <- struct{}{} // the channel has room for the one value
		}
	}
	if w.next != nil {
		w.next.prev = w.prev
	} else {
		r.tail = w.prev
	}
	w.prev, w.next = nil, nil
	r.waiting--
}

// leave takes w out of the queue because its context has ended.
func (r *RateLimiter) leave(w *waiter) {
	r.mu.Lock()
	r.remove(w)
	r.trace("Leave", -1, w)
	r.mu.Unlock()
}

// trace records a step of models/ratelimit. w is nil if the caller does not
// wait, and now is -1 if the step does not look at the clock. The caller holds
// r.mu.
func (r *RateLimiter) trace(action string, now int64, w *waiter) {
	if trace.On {
		if w == nil {
			w = &waiter{}
		}
		state := trace.State{"base": r.base, "n": r.n}
		if now >= 0 {
			state["now"] = now
		}
		trace.Step(r, action, state, trace.Name("c", w))
	}
}
