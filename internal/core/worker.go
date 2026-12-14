package core

import (
	"context"
	"fmt"
	"math"
	"sync/atomic"
	"time"

	"github.com/leonardomso/tick/internal/trace"
)

// CheckLimit panics if n cannot be a limit.
func CheckLimit(n int) {
	if n < 1 {
		panic(fmt.Sprintf("tick: limit must be at least 1, got %d", n))
	}
}

// CheckFunc panics if a function of the user is missing. A wrapper checks it when the
// program creates it, because the stack of a later call does not show that place.
func CheckFunc(name string, isNil bool) {
	if isNil {
		panic("tick: the function of " + name + " must not be nil")
	}
}

// CheckTime panics if a time in the settings is above 0 and below one microsecond. It
// is then a number without a unit, such as 10 instead of 10*time.Millisecond.
func CheckTime(name string, d time.Duration) {
	if d > 0 && d < time.Microsecond {
		panic(fmt.Sprintf("tick: %s is %v. Is the unit missing, as in %d*time.Millisecond?", name, d, int64(d)))
	}
}

// NoLimit is tick.NoLimit. It is the largest int, so "fewer than the limit" is always
// true. Never add to a limit, because that would overflow.
const NoLimit = math.MaxInt

// CheckStreamLimit is [CheckLimit] for a stream, where the limit is also that of the
// results that nobody has read. Without one, a slow reader would fill the memory.
func CheckStreamLimit(n int) {
	CheckLimit(n)
	if n == NoLimit {
		panic("tick: a stream cannot have NoLimit, because its limit also bounds the results that wait for the reader")
	}
}

// Worker is a goroutine that runs tasks until there are none left.
type Worker[T any] interface {
	Work(first T) // runs first, if it is not the zero value, and then the others
	Ended()
}

// Keep runs w.Work, and then w.Ended. If a task ends the goroutine with
// runtime.Goexit, a new one takes over, so that no task is left without a
// worker.
func Keep[T any](w Worker[T], first T) {
	returned := false
	defer func() {
		if returned {
			w.Ended()
		} else {
			var none T
			go Keep(w, none)
		}
	}()
	w.Work(first)
	returned = true
}

// Drain is the life of the work of a Pool or a Batcher, until its Shutdown returns.
// The owner says when work starts and ends, and who can still have work. So Drain
// knows when nothing is left, and if a cancel cut work.
//
// The owner itself refuses new work, under the lock that guards its queue.
type Drain struct {
	Ctx    context.Context // of the work; canceled if Shutdown cannot wait
	cancel context.CancelCauseFunc
	closed error         // the cause of that cancel
	cut    atomic.Bool   // the cancel came before some work was complete
	live   atomic.Int64  // those who can still have work
	idle   chan struct{} // closed when live is 0
}

// NewDrain returns a drain with live users. The first one is the owner, until its
// Shutdown. Each of them can have work until it calls Leave. closed is the cause if
// Await cancels the work.
func NewDrain(closed error, live int) *Drain {
	ctx, cancel := context.WithCancelCause(context.Background())
	d := &Drain{Ctx: ctx, cancel: cancel, closed: closed, idle: make(chan struct{})}
	d.live.Store(int64(live))
	return d
}

// Enter lets one more user in. The caller must be a user itself, or the owner before its
// Shutdown.
func (d *Drain) Enter() { d.live.Add(1) }

// Leave says that a user has no work, and gets none any more.
func (d *Drain) Leave() {
	if d.live.Add(-1) == 0 {
		close(d.idle)
	}
}

// Start must be called before accepted work runs. If it reports false, the work has
// been canceled, and the owner must drop it.
func (d *Drain) Start() bool {
	if d.Ctx.Err() == nil {
		return true
	}
	d.cut.Store(true)
	return false
}

// End must be called after work for which Start reported true. err is the error with
// which it ended. Work that ended without an error is complete, so a cancel did not
// cut it. For an error after the cancel nobody can know if the cancel is the reason,
// so that work counts as cut.
func (d *Drain) End(err error) {
	if err != nil && d.Ctx.Err() != nil {
		d.cut.Store(true)
	}
}

// Await waits until all users have left. If ctx ends first, it cancels the work,
// calls interrupt, and still waits. owner is the name in the error, which says that
// work was cut.
func (d *Drain) Await(ctx context.Context, owner string, interrupt func()) error {
	defer d.cancel(d.closed) // release the context
	d.step("Await", ctx)
	select {
	case <-d.idle:
	case <-ctx.Done():
		done := trace.Order()
		d.step("Cancel", ctx) // before the work can see it
		d.cancel(d.closed)
		done()
		interrupt()
		<-d.idle
	}
	return d.ended(ctx, owner)
}

// Wait waits until all users have left. If ctx ends first, it reports false, and the work
// goes on. It cancels nothing. err is that of [Drain.Await].
func (d *Drain) Wait(ctx context.Context, owner string) (err error, ok bool) { //nolint:revive // ok says if err means something
	d.step("Await", ctx)
	select {
	case <-d.idle:
	case <-ctx.Done():
		select {
		case <-d.idle: // both happened, and the end of the work is better news
		default:
			done := trace.Order() // after the step of the one who ended ctx
			d.step("GoAway", ctx)
			done()
			return nil, false
		}
	}
	defer d.cancel(d.closed) // release the context
	return d.ended(ctx, owner), true
}

// ended returns an error if a cancel cut work. All users have left.
func (d *Drain) ended(ctx context.Context, owner string) error {
	cut := d.cut.Load()
	d.traceReturn(ctx, cut)
	switch {
	case !cut:
		return nil
	case ctx.Err() == nil: // another Shutdown did it
		return fmt.Errorf("tick: %s was stopped before it was done", owner) //nolint:err113 // there is no cause to match
	}
	return fmt.Errorf("tick: %s was stopped before it was done: %w", owner, Canceled(ctx))
}

// Gate counts the users of something that is closed when the last one leaves.
// It starts with one user, the owner.
type Gate struct{ users atomic.Int64 }

// Open lets the owner in.
func (g *Gate) Open() { g.users.Store(1) }

// Enter reports false if the gate has closed.
func (g *Gate) Enter() bool {
	done := trace.Order()
	n := g.users.Load()
	for n != 0 && !g.users.CompareAndSwap(n, n+1) {
		n = g.users.Load()
	}
	g.traceEnter(done, n)
	return n != 0
}

// Leave reports true to the last user, who must then close the resource.
func (g *Gate) Leave() bool {
	done := trace.Order()
	n := g.users.Add(-1)
	g.traceLeave(done, n)
	return n == 0
}
