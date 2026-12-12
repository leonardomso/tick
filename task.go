package tick

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
)

// Task is a started task, and later its result. It is safe for concurrent use.
type Task[T any] struct {
	val      T
	err      error
	finished atomic.Bool // set after val and err, which are then read-only
	mu       sync.Mutex
	done     chan struct{} // created by the first caller that has to wait
}

// Wait waits for the task to finish, and returns its result.
func (t *Task[T]) Wait() (T, error) {
	if done := t.waitChan(); done != nil {
		<-done
	}
	return t.val, t.err
}

// WaitContext is like Wait, but stops waiting when ctx ends. The task itself
// is not canceled.
func (t *Task[T]) WaitContext(ctx context.Context) (T, error) {
	if done := t.waitChan(); done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			var zero T
			return zero, canceled(ctx)
		}
	}
	return t.val, t.err
}

// waitChan returns nil if the task has finished. The channel is created here,
// and not with the task, so that a task nobody waits for does not pay for it.
func (t *Task[T]) waitChan() <-chan struct{} {
	if t.finished.Load() {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.finished.Load() {
		return nil
	}
	if t.done == nil {
		t.done = make(chan struct{})
	}
	return t.done
}

func (t *Task[T]) finish() {
	t.mu.Lock()
	t.finished.Store(true)
	done := t.done
	t.mu.Unlock()
	if done != nil {
		close(done)
	}
}

// single is the index of a task that is not an item of a Map.
const single = -1

// exec calls f and stores its result. It turns a panic into a PanicError, and
// calls the hook around f.
//
// If f calls runtime.Goexit, exec stores ErrGoexit but does not return: the
// goroutine is ending. Callers do their own cleanup in a deferred function.
func exec[T any](ctx context.Context, hook *Hook, name string, index int, f func(context.Context) (T, error), val *T, err *error) {
	started, returned := false, false
	defer func() {
		if !returned {
			*err = unreturned(label(name, index), recover())
		}
		if started {
			hook.end(ctx, name, index, err)
		}
	}()
	if hook != nil {
		ctx = hook.start(ctx, name)
		started = true
	}
	*val, *err = f(ctx)
	returned = true
}

func label(name string, index int) string {
	if index == single {
		return name
	}
	return fmt.Sprintf("%s[%d]", name, index)
}

// worker is a goroutine that runs tasks until there are none left.
type worker[T any] interface {
	work(first T) // runs first, if it is not the zero value, and then the others
	ended()
}

// keep runs w.work, and then w.ended. If a task ends the goroutine with
// runtime.Goexit, a new one takes over, so that no task is left without a
// worker.
func keep[T any](w worker[T], first T) {
	returned := false
	defer func() {
		if returned {
			w.ended()
		} else {
			var none T
			go keep(w, none)
		}
	}()
	w.work(first)
	returned = true
}

// drain is the end of a Pool or a Batcher.
type drain struct {
	ctx    context.Context // of the work; canceled if Shutdown cannot wait
	cancel context.CancelCauseFunc
	idle   chan struct{} // closed when no work is left and none can come
	cut    atomic.Bool   // the cancel reached some work
}

func newDrain() drain {
	ctx, cancel := context.WithCancelCause(context.Background())
	return drain{ctx: ctx, cancel: cancel, idle: make(chan struct{})}
}

// noteCut must be called for work that was dropped or has ended. It records
// whether the cancel came before that.
func (d *drain) noteCut() {
	if d.ctx.Err() != nil {
		d.cut.Store(true)
	}
}

// await waits until the owner, such as a pool, is idle. If ctx ends first, it
// cancels the work with the cause closed, calls interrupt, and still waits.
func (d *drain) await(ctx context.Context, owner string, closed error, interrupt func()) error {
	defer d.cancel(closed) // release the context
	select {
	case <-d.idle:
	case <-ctx.Done():
		d.cancel(closed)
		interrupt()
		<-d.idle
	}
	switch {
	case !d.cut.Load():
		return nil
	case ctx.Err() == nil: // another Shutdown did it
		return fmt.Errorf("tick: %s was stopped before it was done", owner)
	}
	return fmt.Errorf("tick: %s was stopped before it was done: %w", owner, canceled(ctx))
}

// gate counts the users of something that is closed when the last one leaves.
// It starts with one user, the owner.
type gate struct{ users atomic.Int64 }

func (g *gate) open() { g.users.Store(1) }

// enter reports false if the gate has closed.
func (g *gate) enter() bool {
	for {
		n := g.users.Load()
		if n == 0 {
			return false
		}
		if g.users.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

// leave reports true to the last user, who must then close the resource.
func (g *gate) leave() bool { return g.users.Add(-1) == 0 }
