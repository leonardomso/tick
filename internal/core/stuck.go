package core

import (
	"context"
	"log/slog"
	"slices"
	"time"
)

// stuckAfter is the value of Hook.StuckAfter if it is 0.
const stuckAfter = 10 * time.Second

// Watch names the tasks that ignore a cancel, while their owner waits for them. It
// looks once, because no task starts after a cancel.
//
// Its timer belongs to the call that waits. So tick also works in a bubble of
// testing/synctest, where a timer from outside would stop the clock.
type Watch struct {
	ctx     context.Context
	hook    *Hook
	running func() []string
	timer   *time.Timer   // nil if the reports are off
	done    chan struct{} // closed when report has ended
}

// WatchStuck starts a watch over work that has been canceled. ctx is that of the work,
// and hook its hook, or nil. running returns the name of each task that still runs. The
// watch calls it on a goroutine of its own.
//
// The owner calls [Watch.Stop] when the work has ended, and holds no lock then.
func WatchStuck(ctx context.Context, hook *Hook, running func() []string) *Watch {
	w := &Watch{ctx: ctx, hook: hook, running: running}
	if after := StuckTime(hook); after > 0 {
		w.done = make(chan struct{})
		w.timer = time.AfterFunc(after, w.report)
	}
	return w
}

// Stop ends the watch. If a report runs, Stop waits for it. w can be nil.
func (w *Watch) Stop() {
	if w != nil && w.timer != nil && !w.timer.Stop() {
		<-w.done
	}
}

// GiveUp is like Stop, but it does not wait for a report. It returns false if the watch has
// already looked. Then somebody must call Stop later.
func (w *Watch) GiveUp() bool { return w == nil || w.timer == nil || w.timer.Stop() }

func (w *Watch) report() {
	defer close(w.done)
	ReportStuck(w.ctx, w.hook, w.running())
}

// ReportStuck reports each name as a task that ignores its cancel, the first one first.
// It does so also if Stuck calls runtime.Goexit: the deferred calls that remain still run
// then. hook can be nil.
func ReportStuck(ctx context.Context, hook *Hook, names []string) {
	for _, name := range slices.Backward(names) {
		defer hook.stuck(ctx, name) //nolint:revive,gocritic // all of them must run, also after a Goexit
	}
}

// StuckTime returns how long a task may run after its cancel. If it is below 0, there are
// no reports. hook can be nil.
func StuckTime(h *Hook) time.Duration {
	if h == nil || h.StuckAfter == 0 {
		return stuckAfter
	}
	return h.StuckAfter
}

// stuck reports a task that ignores its cancel. h can be nil.
func (h *Hook) stuck(ctx context.Context, name string) {
	if h == nil || h.Stuck == nil {
		h.logStuck(ctx, name)
		return
	}
	defer func() {
		if v := recover(); v != nil {
			h.logStuck(ctx, name)
			logPanic(ctx, newPanicError(name, v))
		}
	}()
	h.Stuck(ctx, TaskInfo{Name: name})
}

func (h *Hook) logStuck(ctx context.Context, name string) {
	slog.WarnContext(ctx, "tick: task still runs after its cancel", "task", name, "after", StuckTime(h))
}
