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
	if trace.On {
		trace.Step(d, "Await", nil, trace.Name("s", ctx))
	}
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
	if trace.On {
		done := trace.Order()
		defer done()
		trace.Step(d, "Cancel", nil, trace.Name("s", ctx))
	}
	d.cancel(closed)
}

func (d *Drain) wasCut(ctx context.Context) bool {
	if trace.On {
		done := trace.Order()
		defer done()
		trace.Step(d, "Return", nil, trace.Name("s", ctx), d.cut.Load())
	}
	return d.cut.Load()
}

// Gate counts the users of something that is closed when the last one leaves.
// It starts with one user, the owner.
type Gate struct{ users atomic.Int64 }

const gateUsers = "users" // the variable of models/gate

// Open lets the owner in.
func (g *Gate) Open() { g.users.Store(1) }

// Enter reports false if the gate has closed.
func (g *Gate) Enter() bool {
	if trace.On {
		done := trace.Order()
		defer done()
	}
	for {
		n := g.users.Load()
		if n == 0 {
			if trace.On {
				trace.Step(g, "Refuse", trace.State{gateUsers: 0})
			}
			return false
		}
		if g.users.CompareAndSwap(n, n+1) {
			if trace.On {
				trace.Step(g, "Enter", trace.State{gateUsers: n + 1})
			}
			return true
		}
	}
}

// Leave reports true to the last user, who must then close the resource.
func (g *Gate) Leave() bool {
	if trace.On {
		done := trace.Order()
		defer done()
	}
	n := g.users.Add(-1)
	if trace.On {
		trace.Step(g, "Leave", trace.State{gateUsers: n})
	}
	return n == 0
}
