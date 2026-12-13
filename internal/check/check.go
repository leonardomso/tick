// Package check holds the helpers of the tests.
package check

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick/internal/core"
)

// ErrBoom is the failure of a task.
var ErrBoom = errors.New("boom")

// Bubble runs f with a fake clock. The test fails if a goroutine that started
// in f is still blocked when f returns. So this is also the check for leaked
// goroutines.
func Bubble(t *testing.T, name string, f func(t *testing.T)) {
	t.Helper()
	t.Run(name, func(t *testing.T) { synctest.Test(t, f) })
}

// Value is a task that returns v.
func Value[T any](v T) func(context.Context) (T, error) {
	return func(context.Context) (T, error) { return v, nil }
}

// Failure is a task that fails with err.
func Failure(err error) func(context.Context) (int, error) {
	return func(context.Context) (int, error) { return 0, err }
}

// Panicking is a task that panics with v.
func Panicking(v any) func(context.Context) (int, error) {
	return func(context.Context) (int, error) { panic(v) }
}

// UntilCanceled is a task that only ends with its context.
func UntilCanceled(ctx context.Context) (int, error) {
	<-ctx.Done()
	return 0, ctx.Err()
}

// After is a task that returns 1 after d.
func After(d time.Duration) func(context.Context) (int, error) {
	return func(context.Context) (int, error) { time.Sleep(d); return 1, nil }
}

// Is fails the test unless err matches target.
func Is(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("got error %v, want one that matches %v", err, target)
	}
}

// NotIs fails the test if err matches target.
func NotIs(t *testing.T, err, target error) {
	t.Helper()
	if errors.Is(err, target) {
		t.Fatalf("got error %v, want one that does not match %v", err, target)
	}
}

// Nil fails the test unless err is nil.
func Nil(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("got error %v, want nil", err)
	}
}

// PanicError fails the test unless err is a panic of task with value. It returns the stack.
func PanicError(t *testing.T, err error, task string, value any) (stack string) {
	t.Helper()
	p, ok := errors.AsType[*core.PanicError](err)
	if !ok {
		t.Fatalf("got error %v, want a PanicError", err)
	}
	if p.Task != task || p.Value != value {
		t.Fatalf("got panic %v of task %q, want %v of %q", p.Value, p.Task, value, task)
	}
	if len(p.Stack) == 0 {
		t.Fatal("PanicError has no stack")
	}
	return string(p.Stack)
}

// Panics fails the test unless f panics.
func Panics(t *testing.T, f func()) {
	t.Helper()
	defer func() {
		t.Helper()
		if recover() == nil {
			t.Fatal("did not panic")
		}
	}()
	f()
}

// Elapsed fails the test unless exactly want has passed since start.
func Elapsed(t *testing.T, start time.Time, want time.Duration) {
	t.Helper()
	if got := time.Since(start); got != want {
		t.Fatalf("took %v, want %v", got, want)
	}
}

// Reports collects what Hook.Panicked receives.
type Reports struct {
	mu   sync.Mutex
	list []*core.PanicError
}

// Hook returns the hook that fills r.
func (r *Reports) Hook() *core.Hook {
	return &core.Hook{Panicked: func(_ context.Context, p *core.PanicError) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.list = append(r.list, p)
	}}
}

// Count is the number of panics so far.
func (r *Reports) Count() int { return len(r.Panics()) }

// Panics returns the panics so far, in the order in which they came.
func (r *Reports) Panics() []*core.PanicError {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.list)
}

// Stuck collects what Hook.Stuck receives.
type Stuck struct {
	start time.Time
	mu    sync.Mutex
	list  []string
}

// NewStuck returns a collector that counts the time from now on.
func NewStuck() *Stuck { return &Stuck{start: time.Now()} }

// Hook returns the hook that fills s.
func (s *Stuck) Hook() *core.Hook {
	return &core.Hook{Stuck: func(ctx context.Context, task core.TaskInfo) {
		s.mu.Lock()
		defer s.mu.Unlock()
		line := fmt.Sprintf("%s at %v", task.Name, time.Since(s.start))
		if ctx.Err() == nil {
			line += " without a cancel"
		}
		s.list = append(s.list, line)
	}}
}

// Got fails the test unless s has exactly these reports, such as "name at 10s". Their order
// does not count.
func (s *Stuck) Got(t *testing.T, want ...string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	got := slices.Sorted(slices.Values(s.list))
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("got the reports %q, want %q", got, want)
	}
}

// Logs replaces the default logger and counts the messages of tick.
type Logs struct {
	slog.Handler

	mu    sync.Mutex
	tasks []string
	lost  []string
}

// CaptureLogs sends the messages of the default logger to the result until the test ends.
func CaptureLogs(t *testing.T) *Logs {
	l := &Logs{Handler: slog.DiscardHandler}
	old := slog.Default()
	slog.SetDefault(slog.New(l))
	t.Cleanup(func() { slog.SetDefault(old) })
	return l
}

// Enabled accepts every message.
func (*Logs) Enabled(context.Context, slog.Level) bool { return true }

// Handle keeps the task of r.
func (l *Logs) Handle(_ context.Context, r slog.Record) error { //nolint:gocritic // slog.Handler asks for it
	l.mu.Lock()
	defer l.mu.Unlock()
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "task" {
			if strings.HasPrefix(r.Message, "tick: nobody read") {
				l.lost = append(l.lost, a.Value.String())
			} else {
				l.tasks = append(l.tasks, a.Value.String())
			}
		}
		return true
	})
	return nil
}

// Lost has the tasks whose errors nobody read. They come from the garbage collector, so
// some can be from an earlier test. Use a name that no other test has.
func (l *Logs) Lost() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.lost)
}

// Count is the number of messages so far, without those of Lost.
func (l *Logs) Count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.tasks)
}

// LateCtx ends only when Done is first asked for, after a wait in which other
// goroutines finish their work. The select that gets it then sees both a
// finished call and an ended context.
type LateCtx struct {
	context.Context

	once sync.Once
	done chan struct{}
}

// LateContext returns a [LateCtx] with the values of parent.
func LateContext(parent context.Context) *LateCtx {
	return &LateCtx{Context: parent, done: make(chan struct{})}
}

// Done waits a second, and then ends c.
func (c *LateCtx) Done() <-chan struct{} {
	c.once.Do(func() { time.Sleep(time.Second); close(c.done) })
	return c.done
}

// Err is nil until Done has ended c.
func (c *LateCtx) Err() error {
	select {
	case <-c.done:
		return context.Canceled
	default:
		return nil
	}
}

type shutdowner interface {
	Shutdown(ctx context.Context) error
}

// Shutdown ends a pool or a batcher, and fails the test if that cuts work.
func Shutdown(t *testing.T, p shutdowner) {
	t.Helper()
	Nil(t, p.Shutdown(context.Background()))
}

// None is the result of a function that has none.
type None = struct{}
