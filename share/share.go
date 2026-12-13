// Package share joins calls for the same key into one call, as singleflight does. All
// the callers get its result.
//
// Use it if many requests need the same thing at the same moment, such as an entry of a
// cache that has just expired. The first caller of [Share.Do] starts the call, and the
// others wait for its result.
package share

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

// ErrCycle is in the error of [Share.Do] if the call would wait for itself. For
// example, the call for one key asks for a second key, and the call for the
// second key asks for the first one. The error also matches
// [tick.ErrNotStarted].
var ErrCycle = errors.New("tick: shared calls wait for each other")

// Share joins callers that ask for the same key into one call of its function.
// Its methods are safe for concurrent use.
//
// It is not a cache. Only the callers that waited for a call get its result,
// and the next caller starts a new call.
//
// A Share needs no shutdown. It has no goroutine while it has no work. The last
// caller of a call cancels it and waits for it.
//
// A Share needs no [tick.Limit]. Each call has at least one caller that waits
// in [Share.Do]. So there are never more calls than callers.
type Share[K comparable, T any] struct {
	name  string
	f     func(context.Context, K) (T, error)
	first bool // Values is FirstCaller

	mu    sync.Mutex
	calls map[K]*call[T]
}

type call[T any] struct {
	root    root
	ctx     context.Context // derives from root
	cancel  context.CancelCauseFunc
	hook    *core.Hook
	callers int // callers that still wait; guarded by Share.mu

	val  T
	err  error
	done chan struct{}
}

// root is the first context of a call. It is a part of the call, so that it needs no
// memory of its own.
type root struct {
	context.Context // has only the hook, or the values of the first caller

	node node
}

func (r *root) Value(key any) any {
	if key == (nodeKey{}) {
		return &r.node
	}
	return r.Context.Value(key)
}

// Policy has the settings of a [Share]. Its zero value is that of [New].
type Policy struct {
	// Values says which values the context of a call has. The default is [NoValues].
	Values Values
}

// Values says which values the context of a call has, next to its [tick.Hook].
type Values uint8

const (
	// NoValues gives a call no values, because it belongs to several callers.
	NoValues Values = iota
	// FirstCaller gives a call the values of the caller that started it, such as the trace
	// of its request. It takes neither the cancel nor the deadline of that caller.
	//
	// The other callers get the same result. So f must not take a user, a tenant or a
	// permission from the context. Put them in the key.
	FirstCaller
)

// New returns a Share that calls f for a key. The name appears in panics and in
// the [tick.Hook].
//
// New panics if f is nil.
func New[K comparable, T any](name string, f func(context.Context, K) (T, error)) *Share[K, T] {
	core.CheckFunc("share.New", f == nil)
	return NewWith(name, f, Policy{})
}

// NewWith is like [New], with settings.
//
// NewWith panics if f is nil, or if policy.Values is none of the constants.
func NewWith[K comparable, T any](name string, f func(context.Context, K) (T, error), policy Policy) *Share[K, T] {
	core.CheckFunc("share.NewWith", f == nil)
	if policy.Values > FirstCaller {
		panic(fmt.Sprintf("tick: share.Policy.Values must be NoValues or FirstCaller, got %d", policy.Values))
	}
	return &Share[K, T]{name: name, f: f, first: policy.Values == FirstCaller, calls: make(map[K]*call[T])}
}

// Do returns the result of f for key. If a call for key is running, Do joins it
// and does not start another. Calls for different keys are independent. If ctx
// has already ended, Do starts no call and joins none, and the error matches
// [tick.ErrNotStarted].
//
// # A caller that leaves
//
// If ctx ends, Do returns at once, unless the result is ready. The call
// continues while other callers wait for it. The last caller to leave cancels
// the call and waits for its end. If f ignores that cancel, Stuck of the
// [tick.Hook] gets the name of the Share. A caller that comes during that time starts a
// new call, and does not see the cancel.
//
// # Errors
//
// Each caller gets the error or the panic of the call. A panic is also reported
// once, through [tick.Hook] or the log. If f calls [runtime.Goexit], each
// caller gets [tick.ErrGoexit].
//
// # The context of f
//
// One call serves several callers, so its context has no values of ctx, unless Values of
// the [Policy] says so. It has the [tick.Hook] of the first caller.
//
// # Calls inside calls
//
// f may call Do for another key, of this Share or of another one. It must pass
// the context that it got. Do returns [ErrCycle] if calls would wait for each
// other without end.
//
// Do finds out who waits from ctx, which has two effects. If f calls Do on
// another goroutine with that ctx, the call of f counts as waiting. And Do does
// not see a wait that goes through a batch.Batcher, because a batch has its own
// context.
func (s *Share[K, T]) Do(ctx context.Context, key K) (T, error) {
	var zero T
	if ctx.Err() != nil {
		return zero, core.NotStarted(s.name, core.Canceled(ctx))
	}
	caller, _ := ctx.Value(nodeKey{}).(*node)
	d := traceNewDo()
	c, ok := s.join(ctx, caller, key, d)
	if !ok {
		return zero, core.NotStarted(s.name, ErrCycle)
	}
	if caller != nil {
		defer caller.unwait(&c.root.node)
	}
	select {
	case <-c.done:
	case <-ctx.Done():
		select {
		case <-c.done: // a result that is ready wins
		default:
			if err := s.leave(ctx, key, c, d); err != nil {
				return zero, err
			}
		}
	}
	s.traceTake(d, false)
	return c.val, c.err
}

// join returns the call for key, and starts it if there is none. It reports
// false if caller, the call that asks, would then wait for itself.
func (s *Share[K, T]) join(ctx context.Context, caller *node, key K, d *int) (*call[T], bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if trace.On {
		done := trace.Order()
		defer done()
	}
	if c := s.calls[key]; c != nil {
		if caller != nil && !caller.wait(&c.root.node) {
			s.traceCycle(caller, key)
			return nil, false
		}
		c.callers++
		s.traceJoin("JoinOld", caller, key, c, d)
		return c, true
	}
	base, hook := context.Background(), core.HookFrom(ctx)
	if s.first {
		base = context.WithoutCancel(ctx)
	} else if hook != nil {
		base = tick.WithHook(base, hook)
	}
	c := &call[T]{root: root{Context: base}, hook: hook, callers: 1, done: make(chan struct{})}
	c.ctx, c.cancel = context.WithCancelCause(&c.root)
	if caller != nil {
		caller.wait(&c.root.node) // a new call waits for nothing, so this is no cycle
	}
	if self := key; self == key { // false for NaN, which a map could not delete
		s.calls[key] = c
	}
	s.traceJoin("JoinNew", caller, key, c, d)
	go s.run(key, c)
	return c, true
}

func (s *Share[K, T]) run(key K, c *call[T]) {
	ctx := c.ctx
	// Deferred, because f and the hook may call runtime.Goexit.
	defer func() {
		s.traceClose(c)
		c.cancel(nil) // release the context
		close(c.done)
	}()
	defer func() {
		s.traceFinish(c)
		s.forget(key, c) // first, so that Panicked can call Do for key
		core.ReportAll(ctx, c.hook, c.err)
	}()
	core.Exec(ctx, c.hook, s.name, core.Single, func(ctx context.Context) (T, error) {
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
	s.traceForget(key, c)
}

// leave takes a caller out of c. The last one cancels c and waits for it. It
// returns nil if c then ended with a result of its own, which is not thrown
// away.
func (s *Share[K, T]) leave(ctx context.Context, key K, c *call[T], d *int) error {
	err := core.Canceled(ctx)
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
	s.traceLeave(key, c, d)
	s.mu.Unlock()
	if last {
		s.traceCancel(d) // before the call can see it
		c.cancel(err)
		watch := core.WatchStuck(c.ctx, c.hook, func() []string { return []string{s.name} })
		<-c.done
		watch.Stop()
		if !core.Echoes(c.ctx, c.err) {
			return nil
		}
		s.traceTake(d, true)
		if failure := core.BesideCancel(c.ctx, c.err); failure != nil { // more went wrong than the cancel
			err = fmt.Errorf("%w: %w", err, core.MarkRan(true, failure))
		}
		return fmt.Errorf("tick: shared call %q was canceled: %w", s.name, err)
	}
	return fmt.Errorf("tick: shared call %q is still running: %w", s.name, err)
}

// node is a call in the graph of calls that wait for other calls. All the
// Shares of a program have one graph, since a cycle can lead through several. A
// call finds its own node in its context.
type node struct {
	waits []*node // a node is here once for each Do; guarded by graph
}

type nodeKey struct{}

// graph guards every node. Only a call that asks for another call
// takes it. It is taken after Share.mu.
var graph sync.Mutex //nolint:gochecknoglobals // a cycle can go through several Shares

// wait records that n waits for target. It reports false, and records nothing,
// if target already waits for n, directly or through others.
func (n *node) wait(target *node) bool {
	graph.Lock()
	defer graph.Unlock()
	if target.reaches(n, make(map[*node]bool)) {
		return false
	}
	n.waits = append(n.waits, target)
	return true
}

func (n *node) reaches(target *node, seen map[*node]bool) bool {
	if n == target {
		return true
	}
	if seen[n] {
		return false
	}
	seen[n] = true
	return slices.ContainsFunc(n.waits, func(next *node) bool { return next.reaches(target, seen) })
}

// unwait removes what one wait recorded.
func (n *node) unwait(target *node) {
	if trace.On {
		done := trace.Order()
		defer done()
	}
	graph.Lock()
	defer graph.Unlock()
	i := slices.Index(n.waits, target)
	n.waits = slices.Delete(n.waits, i, i+1)
	n.traceUnwait(target)
}
