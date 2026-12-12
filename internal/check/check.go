// Package check holds the helpers of the tests.
package check

import (
	"context"
	"errors"
	"log/slog"
	"slices"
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

func Value[T any](v T) func(context.Context) (T, error) {
	return func(context.Context) (T, error) { return v, nil }
}

func Failure(err error) func(context.Context) (int, error) {
	return func(context.Context) (int, error) { return 0, err }
}

func Panicking(v any) func(context.Context) (int, error) {
	return func(context.Context) (int, error) { panic(v) }
}

// UntilCanceled is a task that only ends with its context.
func UntilCanceled(ctx context.Context) (int, error) {
	<-ctx.Done()
	return 0, ctx.Err()
}

func After(d time.Duration) func(context.Context) (int, error) {
	return func(context.Context) (int, error) { time.Sleep(d); return 1, nil }
}

func Is(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("got error %v, want one that matches %v", err, target)
	}
}

func NotIs(t *testing.T, err, target error) {
	t.Helper()
	if errors.Is(err, target) {
		t.Fatalf("got error %v, want one that does not match %v", err, target)
	}
}

func Nil(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("got error %v, want nil", err)
	}
}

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

// Logs replaces the default logger and counts the messages of tick.
type Logs struct {
	slog.Handler
	mu    sync.Mutex
	tasks []string
}

func CaptureLogs(t *testing.T) *Logs {
	l := &Logs{Handler: slog.DiscardHandler}
	old := slog.Default()
	slog.SetDefault(slog.New(l))
	t.Cleanup(func() { slog.SetDefault(old) })
	return l
}

func (l *Logs) Enabled(context.Context, slog.Level) bool { return true }

func (l *Logs) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "task" {
			l.tasks = append(l.tasks, a.Value.String())
		}
		return true
	})
	return nil
}

func (l *Logs) Count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.tasks)
}

// lateCtx ends only when Done is first asked for, after a wait in which other
// goroutines finish their work. The select that gets it then sees both a
// finished call and an ended context.
type lateCtx struct {
	context.Context
	once sync.Once
	done chan struct{}
}

func LateContext(parent context.Context) *lateCtx {
	return &lateCtx{Context: parent, done: make(chan struct{})}
}

func (c *lateCtx) Done() <-chan struct{} {
	c.once.Do(func() { time.Sleep(time.Second); close(c.done) })
	return c.done
}

func (c *lateCtx) Err() error {
	select {
	case <-c.done:
		return context.Canceled
	default:
		return nil
	}
}

// Shutdown ends a pool or a batcher, and fails the test if that cuts work.
func Shutdown(t *testing.T, p interface{ Shutdown(context.Context) error }) {
	t.Helper()
	Nil(t, p.Shutdown(context.Background()))
}

// None is the result of a function that has none.
type None = struct{}
