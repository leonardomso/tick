package core

import (
	"context"
	"log/slog"
	"runtime"
	"sync/atomic"

	"github.com/leonardomso/tick/internal/trace"
)

// lostError is the error of a failed task until somebody reads it. It stands in the
// task for the real error, so a task that succeeds pays nothing for it.
type lostError struct {
	err  error // of the task
	read atomic.Bool

	ctx  context.Context
	hook *Hook
	name string
}

func (l *lostError) Error() string { return l.err.Error() }

// WatchError reports the error of t if the garbage collector finds t before anybody has
// read that error. Call it before [Finish], and only for an error that no other way
// reports. ctx must not lead to t, because t would then never be garbage.
func WatchError[T any](ctx context.Context, hook *Hook, name string, t *Task[T]) {
	l := &lostError{err: t.err, ctx: ctx, hook: hook, name: name}
	t.err = l
	runtime.AddCleanup(t, func(l *lostError) {
		if !l.collected() {
			go l.report() // the hook can block, and then no other cleanup of the program would run
		}
	}, l)
}

// seen returns the real error of a task, for a caller that reads it.
func seen(err error) error {
	if l, ok := err.(*lostError); ok { //nolint:errorlint // only a task has it, and never inside another error
		l.stepLook()
		done := trace.Order()
		defer done()
		l.step("Mark")
		if l.read.CompareAndSwap(false, true) {
			l.ctx, l.hook = nil, nil // nobody needs them now, and the caller can keep the task for long
		}
		return l.err
	}
	return err
}

// collected reports whether somebody has read the error, when the garbage collector has
// found the task.
func (l *lostError) collected() bool {
	done := trace.Order()
	defer done()
	read := l.read.Load()
	l.stepCollect(read)
	return read
}

// ReportLost reports err, the error of the task name, at once and on this goroutine. Use it
// if the owner of the task can be gone. hook can be nil.
func ReportLost(ctx context.Context, hook *Hook, name string, err error) {
	(&lostError{err: err, ctx: ctx, hook: hook, name: name}).report()
}

func (l *lostError) report() {
	if l.hook == nil || l.hook.Lost == nil {
		l.log()
		return
	}
	defer func() {
		if v := recover(); v != nil {
			l.log()
			logPanic(l.ctx, newPanicError(l.name, v))
		}
	}()
	l.hook.Lost(l.ctx, TaskInfo{Name: l.name}, l.err)
}

func (l *lostError) log() {
	slog.ErrorContext(l.ctx, "tick: nobody read the error of a task", "task", l.name, "error", l.err)
}
