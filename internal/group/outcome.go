package group

import (
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/leonardomso/tick/internal/core"
)

// outcome decides what the failures of a group mean: which ones are kept, which
// ones cancel the group, and what the final error is. It starts nothing and waits
// for nothing.
type outcome struct {
	ctx     context.Context
	cancel  context.CancelCauseFunc
	collect bool // RunAll
	failed  bool // a failure canceled the context; guarded by mu

	mu   sync.Mutex
	errs []error // failures, the first one first
	cut  error   // the parent context ended and cut work short
}

func (o *outcome) open(parent context.Context, collect bool) {
	o.ctx, o.cancel = context.WithCancelCause(parent)
	o.collect = collect
}

// fail records the error of a task, and cancels the group if needed.
func (o *outcome) fail(err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.record(err)
}

// add records the error of a cleanup. It cancels nothing, because all work is done.
func (o *outcome) add(err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.errs = append(o.errs, err)
}

// result is the final error.
func (o *outcome) result() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	errs := o.errs
	if o.cut != nil {
		errs = append([]error{o.cut}, errs...)
	}
	if len(errs) == 1 {
		return errs[0]
	}
	return errors.Join(errs...)
}

// hasFailed reports whether the group has recorded a failure.
func (o *outcome) hasFailed() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.errs) > 0
}

func (o *outcome) record(err error) {
	o.noteParent()
	first := len(o.errs) == 0
	known, fresh := o.judge(err)
	if !known { // no call of Split, because one more frame makes the stack of a new worker grow
		o.keep(err, first, fresh)
		return
	}
	for _, e := range core.Split(err, o.knows) {
		o.keep(e, first, o.hasNewPanic(e))
	}
}

// keep records err, or a part of it. first says that no error came before, and
// fresh that err holds a new panic.
func (o *outcome) keep(err error, first, fresh bool) {
	if o.collect || fresh || first {
		o.errs = append(o.errs, err)
	}
	if !o.collect || fresh {
		o.stop(err)
	}
}

// judge reports whether err says nothing new: only that the context ended, or a
// panic that another task returned too. fresh reports whether err holds a panic
// that is not recorded yet.
func (o *outcome) judge(err error) (known, fresh bool) {
	switch core.MeaningOf(o.ctx, err) {
	case core.Echo:
		return true, false
	case core.NewPanic:
		fresh = o.hasNewPanic(err)
		return !fresh, fresh
	case core.Success, core.NeverRan, core.Failure:
	}
	return false, false
}

func (o *outcome) knows(err error) bool {
	known, _ := o.judge(err)
	return known
}

// stop cancels the group because of a failure.
func (o *outcome) stop(err error) {
	o.failed = o.failed || o.ctx.Err() == nil
	o.cancel(err)
}

// hasNewPanic reports whether err holds a panic that is not recorded yet.
func (o *outcome) hasNewPanic(err error) bool {
	for p := range core.NewPanics(o.ctx, err) {
		if !slices.ContainsFunc(o.errs, func(e error) bool { return errors.Is(e, p) }) {
			return true
		}
	}
	return false
}

// noteParent records that the context ended, unless a failure did it.
func (o *outcome) noteParent() {
	if o.cut == nil && !o.failed && o.ctx.Err() != nil {
		o.cut = core.Canceled(o.ctx)
	}
}

// failBody records the error that the function passed to Run returned. It often
// wraps the errors of tasks, which are already recorded. It then replaces them,
// to keep what f added.
func (o *outcome) failBody(err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	echo := core.Echoes(o.ctx, err)
	if echo {
		o.noteParent()
	}
	rest, refusal := without(o.errs, err)
	switch {
	case echo && o.cut != nil:
		o.errs, o.cut = rest, core.CanceledAs(o.ctx, err)
	case len(rest) == len(o.errs):
		o.record(err)
	case echo && refusal:
		h := hold(o.errs)
		for _, e := range core.Split(err, o.knows) {
			if !h.holds(e) || o.hasNewPanic(e) {
				o.record(e)
			}
		}
	default: // old failures do not show that the parent context cut any work
		fresh := o.hasNewPanic(err)
		rest = append(rest, err)
		o.errs = rest
		if fresh {
			o.noteParent()
			o.stop(err)
		}
	}
}
