package core

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/leonardomso/tick/internal/trace"
)

// CheckLimit panics if n cannot be a limit.
func CheckLimit(n int) {
	if n < 1 {
		panic(fmt.Sprintf("tick: limit must be at least 1, got %d", n))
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

// Drain is the end of a Pool or a Batcher.
type Drain struct {
	Ctx    context.Context // of the work; canceled if Shutdown cannot wait
	Idle   chan struct{}   // the owner closes it when no work is left and none can come
	cancel context.CancelCauseFunc
	cut    atomic.Bool // the cancel came before some work was complete
}

// NewDrain returns the drain of an owner that can have work.
func NewDrain() *Drain {
	ctx, cancel := context.WithCancelCause(context.Background())
	return &Drain{Ctx: ctx, Idle: make(chan struct{}), cancel: cancel}
}

// NoteCut must be called for work that was dropped or has ended. err says why it
// was dropped, or is the error with which it ended. Work that ended without an
// error is complete, so a cancel did not cut it. For an error after the cancel
// nobody can know if the cancel is the reason, so that work counts as cut.
func (d *Drain) NoteCut(err error) {
	if err != nil && d.Ctx.Err() != nil {
		d.cut.Store(true)
	}
}

// Await waits until the owner, such as a pool, is idle. If ctx ends first, it
// cancels the work with the cause closed, calls interrupt, and still waits.
func (d *Drain) Await(ctx context.Context, owner string, closed error, interrupt func()) error {
	defer d.cancel(closed) // release the context
	d.step("Await", ctx)
	select {
	case <-d.Idle:
	case <-ctx.Done():
		d.stop(ctx, closed)
		interrupt()
		<-d.Idle
	}
	switch {
	case !d.wasCut(ctx):
		return nil
	case ctx.Err() == nil: // another Shutdown did it
		return fmt.Errorf("tick: %s was stopped before it was done", owner) //nolint:err113 // there is no cause to match
	}
	return fmt.Errorf("tick: %s was stopped before it was done: %w", owner, Canceled(ctx))
}

func (d *Drain) stop(ctx context.Context, closed error) {
	done := trace.Order()
	d.step("Cancel", ctx) // before the work can see it
	d.cancel(closed)
	done()
}

func (d *Drain) wasCut(ctx context.Context) bool {
	cut := d.cut.Load()
	d.traceReturn(ctx, cut)
	return cut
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
