package tick_test

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
)

var errBoom = errors.New("boom")

// bubble runs f with a fake clock. synctest fails the test if a goroutine
// started in f is still blocked when f returns, so this is also the check for
// leaked goroutines.
func bubble(t *testing.T, name string, f func(t *testing.T)) {
	t.Helper()
	t.Run(name, func(t *testing.T) { synctest.Test(t, f) })
}

func value[T any](v T) func(context.Context) (T, error) {
	return func(context.Context) (T, error) { return v, nil }
}

func failure(err error) func(context.Context) (int, error) {
	return func(context.Context) (int, error) { return 0, err }
}

func panicking(v any) func(context.Context) (int, error) {
	return func(context.Context) (int, error) { panic(v) }
}

// untilCanceled is a task that only ends with its context.
func untilCanceled(ctx context.Context) (int, error) {
	<-ctx.Done()
	return 0, ctx.Err()
}

func after(d time.Duration) func(context.Context) (int, error) {
	return func(context.Context) (int, error) { time.Sleep(d); return 1, nil }
}

func wantIs(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("got error %v, want one that matches %v", err, target)
	}
}

func wantNotIs(t *testing.T, err, target error) {
	t.Helper()
	if errors.Is(err, target) {
		t.Fatalf("got error %v, want one that does not match %v", err, target)
	}
}

func wantNil(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("got error %v, want nil", err)
	}
}

func wantPanicError(t *testing.T, err error, task string, value any) (stack string) {
	t.Helper()
	p, ok := errors.AsType[*tick.PanicError](err)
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

func wantPanic(t *testing.T, f func()) {
	t.Helper()
	defer func() {
		t.Helper()
		if recover() == nil {
			t.Fatal("did not panic")
		}
	}()
	f()
}

func wantElapsed(t *testing.T, start time.Time, want time.Duration) {
	t.Helper()
	if got := time.Since(start); got != want {
		t.Fatalf("took %v, want %v", got, want)
	}
}

// reports collects what Hook.Panicked receives.
type reports struct {
	mu   sync.Mutex
	list []*tick.PanicError
}

func (r *reports) hook() *tick.Hook {
	return &tick.Hook{Panicked: func(_ context.Context, p *tick.PanicError) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.list = append(r.list, p)
	}}
}

func (r *reports) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.list)
}

// logs replaces the default logger and counts the messages of tick.
type logs struct {
	slog.Handler
	mu    sync.Mutex
	tasks []string
}

func captureLogs(t *testing.T) *logs {
	l := &logs{Handler: slog.DiscardHandler}
	old := slog.Default()
	slog.SetDefault(slog.New(l))
	t.Cleanup(func() { slog.SetDefault(old) })
	return l
}

func (l *logs) Enabled(context.Context, slog.Level) bool { return true }

func (l *logs) Handle(_ context.Context, r slog.Record) error {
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

func (l *logs) count() int {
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

func newLate(parent context.Context) *lateCtx {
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
