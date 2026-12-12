package tick

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
)

// ErrShareCycle is in the error of [Share.Do] if the call would wait for itself.
// The call of one key asks for a second key, and the call of the second key asks
// for the first one, for example. The error also matches [ErrNotStarted].
var ErrShareCycle = errors.New("tick: shared calls wait for each other")

// Share joins callers that ask for the same key into one call of its function.
// Its methods are safe for concurrent use.
//
// It is not a cache: the result is handed to the callers that waited for the
// call, and the next caller starts a new call. It has no goroutine while it is
// idle, and needs no Shutdown, because the last caller of a call cancels it and
// waits for it.
//
// Share has no [Limit]. Each call has at least one caller that waits in
// [Share.Do], so the calls never outnumber those callers, and the caller
// chooses that number.
type Share[K comparable, T any] struct {
	name string
	f    func(context.Context, K) (T, error)

	mu    sync.Mutex
	calls map[K]*call[T]
}

type call[T any] struct {
	node    shareNode
	ctx     context.Context
	cancel  context.CancelCauseFunc
	callers int // callers that still wait; guarded by Share.mu

	val  T
	err  error
	done chan struct{}
}

// NewShare returns a Share that calls f for a key. The name is used in panics
// and for the [Hook].
//
// NewShare panics if f is nil.
func NewShare[K comparable, T any](name string, f func(context.Context, K) (T, error)) *Share[K, T] {
	if f == nil {
		panic("tick: share function must not be nil")
	}
	return &Share[K, T]{name: name, f: f, calls: make(map[K]*call[T])}
}

// Do returns the result of f for key. If a call for key is running, Do joins it
// instead of starting another. Calls for different keys are independent.
//
// If ctx ends, Do returns at once, unless the result is ready. The call goes on
// while other callers wait for it. The last caller to leave cancels the call
// and waits for it to end. A caller that arrives meanwhile starts a new call,
// and does not see the cancel.
//
// An error or a panic of the call is returned to each caller, and a panic is
// also reported once through [Hook.Panicked] or the log. If f calls
// [runtime.Goexit], each caller gets [ErrGoexit]. Since the call serves several
// callers, its context has no values of ctx, except that the [Hook] of the
// first caller observes it.
//
// The function of a Share may call Do for another key, of this Share or of
// another one, with its own ctx. Do refuses with [ErrShareCycle] if that would
// make calls wait for each other, since neither would ever end. It knows who
// waits from ctx. So it counts a call as waiting also if Do runs on another
// goroutine that has the ctx of the call, and it does not see a wait that leads
// through a [Batcher], whose batches have a context of their own.
//
// If ctx has already ended, Do starts no call and joins none, and the error
// matches [ErrNotStarted].
func (s *Share[K, T]) Do(ctx context.Context, key K) (T, error) {
	var zero T
	if ctx.Err() != nil {
		return zero, notStarted(s.name, canceled(ctx))
	}
	caller, _ := ctx.Value(shareNodeKey{}).(*shareNode)
	c, ok := s.join(ctx, caller, key)
	if !ok {
		return zero, notStarted(s.name, ErrShareCycle)
	}
	if caller != nil {
		defer caller.unwait(&c.node)
	}
	select {
	case <-c.done:
	case <-ctx.Done():
		select {
		case <-c.done: // a result that is ready wins
		default:
			if err := s.leave(ctx, key, c); err != nil {
				return zero, err
			}
		}
	}
	return c.val, c.err
}

// join returns the call for key, and starts it if there is none. It reports
// false if caller, the call that asks, would then wait for itself.
func (s *Share[K, T]) join(ctx context.Context, caller *shareNode, key K) (*call[T], bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c := s.calls[key]; c != nil {
		if caller != nil && !caller.wait(&c.node) {
			return nil, false
		}
		c.callers++
		return c, true
	}
	base := context.Background()
	if hook := hookFrom(ctx); hook != nil {
		base = WithHook(base, hook)
	}
	c := &call[T]{callers: 1, done: make(chan struct{})}
	c.ctx, c.cancel = context.WithCancelCause(context.WithValue(base, shareNodeKey{}, &c.node))
	if caller != nil {
		caller.wait(&c.node) // a new call waits for nothing, so this is no cycle
	}
	if self := key; self == key { // false for NaN, which a map could not delete
		s.calls[key] = c
	}
	go s.run(key, c)
	return c, true
}

func (s *Share[K, T]) run(key K, c *call[T]) {
	ctx := c.ctx
	// Deferred, because f and the hook may call runtime.Goexit.
	defer func() {
		c.cancel(nil) // release the context
		close(c.done)
	}()
	defer func() {
		s.forget(key, c) // first, so that Panicked can call Do for key
		hookFrom(ctx).reportAll(ctx, c.err)
	}()
	exec(ctx, hookFrom(ctx), s.name, single, func(ctx context.Context) (T, error) {
		return s.f(ctx, key)
	}, &c.val, &c.err)
}

// forget makes the next caller start a new call.
func (s *Share[K, T]) forget(key K, c *call[T]) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.calls[key] == c {
		delete(s.calls, key)
	}
}

// leave takes a caller out of c. The last one cancels c and waits for it. It
// returns nil if c then ended with a result of its own, which is not thrown
// away.
func (s *Share[K, T]) leave(ctx context.Context, key K, c *call[T]) error {
	err := canceled(ctx)
	s.mu.Lock()
	c.callers--
	last := c.callers == 0
	if last {
		// A new caller must start a call of its own, not join one that is
		// being canceled.
		if s.calls[key] == c {
			delete(s.calls, key)
		}
	}
	s.mu.Unlock()
	if last {
		c.cancel(err)
		<-c.done
		if !echoes(c.ctx, c.err) {
			return nil
		}
		return fmt.Errorf("tick: shared call %q was canceled: %w", s.name, err)
	}
	return fmt.Errorf("tick: shared call %q is still running: %w", s.name, err)
}

// shareNode is a call in the graph of calls that wait for other calls. All the
// Shares of a program have one graph, since a cycle can lead through several. A
// call finds its own node in its context.
type shareNode struct {
	waits []*shareNode // a node is here once for each Do; guarded by shareGraph
}

type shareNodeKey struct{}

// shareGraph guards every shareNode. Only a call that asks for another call
// takes it. It is taken after Share.mu.
var shareGraph sync.Mutex

// wait records that n waits for target. It reports false, and records nothing,
// if target already waits for n, directly or through others.
func (n *shareNode) wait(target *shareNode) bool {
	shareGraph.Lock()
	defer shareGraph.Unlock()
	if target.reaches(n, make(map[*shareNode]bool)) {
		return false
	}
	n.waits = append(n.waits, target)
	return true
}

func (n *shareNode) reaches(target *shareNode, seen map[*shareNode]bool) bool {
	if n == target {
		return true
	}
	if seen[n] {
		return false
	}
	seen[n] = true
	return slices.ContainsFunc(n.waits, func(next *shareNode) bool { return next.reaches(target, seen) })
}

// unwait removes what one wait recorded.
func (n *shareNode) unwait(target *shareNode) {
	shareGraph.Lock()
	defer shareGraph.Unlock()
	i := slices.Index(n.waits, target)
	n.waits = slices.Delete(n.waits, i, i+1)
}
