package tick

import (
	"context"
	"fmt"
	"math"
	"math/bits"
	"sync"
	"time"
)

// RateLimiter allows count starts in each per, spread evenly, and up to burst
// starts at once after a quiet time. Create it with [NewRateLimiter].
//
// All callers of Wait and all tasks wrapped by one limiter share it. It starts
// no goroutine, so it needs no owner.
type RateLimiter struct {
	count  uint64 // starts in each period
	per    uint64 // length of a period, in nanoseconds
	credit uint64 // burst - 1: how many slots a start may be ahead of its time
	origin time.Time

	mu sync.Mutex
	// The slot after the last start is at base + n*per/count, in nanoseconds
	// since origin. Keeping n below count and moving base by a whole period
	// whenever n reaches count makes every slot exact: a rounded interval
	// would drift.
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

// NewRateLimiter returns a limiter that allows count starts in each per, and up
// to burst starts at once after a quiet time. A burst of 1 spreads the starts
// evenly. It panics if count, per or burst is below 1.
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

// Wait blocks until the caller may start. Callers are served in the order in
// which they arrived.
//
// If ctx has a deadline that comes before the turn of the caller, Wait fails at
// once, and the error matches [context.DeadlineExceeded]. A caller that fails
// this way takes no turn. A caller that is canceled while it waits gives its
// turn back, and the callers behind it move up.
//
// The errors of Wait match [ErrNotStarted]. If ctx has ended, they also match its
// error and its cause.
func (r *RateLimiter) Wait(ctx context.Context) error {
	if ctx.Err() != nil {
		return limiterCanceled(ctx)
	}
	r.mu.Lock()
	now := int64(time.Since(r.origin))
	// The path with no waiting must not allocate.
	if r.head == nil && r.ready(now) {
		r.take(now)
		r.mu.Unlock()
		return nil
	}
	if dl, ok := ctx.Deadline(); ok {
		turn := max(now, r.turn(now, r.waiting))
		if turn >= int64(dl.Sub(r.origin)) {
			r.mu.Unlock()
			return fmt.Errorf("%w: rate limiter: the turn is in %v, after the deadline: %w",
				ErrNotStarted, time.Duration(turn-now), context.DeadlineExceeded)
		}
	}
	w := &waiter{wake: make(chan struct{}, 1)}
	r.push(w)
	first := r.head == w
	r.mu.Unlock()

	if !first {
		select {
		case <-w.wake:
		case <-ctx.Done():
			r.leave(w)
			return limiterCanceled(ctx)
		}
	}
	for {
		r.mu.Lock()
		if ctx.Err() != nil {
			r.remove(w)
			r.mu.Unlock()
			return limiterCanceled(ctx)
		}
		now := int64(time.Since(r.origin))
		if r.ready(now) {
			r.take(now)
			r.remove(w)
			r.mu.Unlock()
			return nil
		}
		d := time.Duration(r.turn(now, 0) - now)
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
// fails, f is not called and the task returns the error of Wait. Wrap the
// innermost call: with [Retry] and [Hedge] outside, each attempt and each copy
// takes a turn, while a limiter around them lets their extra calls pass.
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
	return fmt.Errorf("%w: rate limiter: %w", ErrNotStarted, canceled(ctx))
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
	return r.at(base, n, -int64(r.credit))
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

// advance moves the slot by k starts.
func (r *RateLimiter) advance(base int64, n, k uint64) (int64, uint64) {
	n += k // k is a queue length, so this cannot overflow n < count <= MaxInt64
	periods, n := n/r.count, n%r.count
	hi, lo := bits.Mul64(periods, r.per)
	if hi != 0 || lo > math.MaxInt64 {
		return math.MaxInt64, 0
	}
	return satAdd(base, int64(lo)), n
}

// at returns the time of slot n + shift, counted from base, rounded down. It
// saturates instead of overflowing.
func (r *RateLimiter) at(base int64, n uint64, shift int64) int64 {
	if shift < 0 {
		// Both are below 2^63, so the difference fits.
		s := int64(n) - int64(uint64(-shift))
		if s >= 0 {
			return satAdd(base, r.span(uint64(s), false))
		}
		return satAdd(base, -r.span(uint64(-s), true))
	}
	return satAdd(base, r.span(n, false))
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

func satAdd(a, b int64) int64 {
	switch {
	case b > 0 && a > math.MaxInt64-b:
		return math.MaxInt64
	case b < 0 && a < math.MinInt64-b:
		return math.MinInt64
	}
	return a + b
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

func (r *RateLimiter) leave(w *waiter) {
	r.mu.Lock()
	r.remove(w)
	r.mu.Unlock()
}
