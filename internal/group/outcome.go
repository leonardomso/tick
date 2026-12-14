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
	ctx    context.Context
	cancel context.CancelCauseFunc
	mode   mode
	ours   bool // a failure canceled the context, or the owner of a Scope; guarded by mu

	mu    sync.Mutex
	errs  []error // failures, the first one first
	cut   error   // the parent context ended and cut work short
	words bool    // cut has the words of a task or of the body
	late  bool    // a Drain has returned without the end of the tasks
}

// mode says what a failure does. A new panic is always kept, and always cancels.
type mode uint8

const (
	firstFailure mode = iota // the first failure cancels the others, and only it is kept
	allFailures              // each failure is kept, and none cancels
	joinFailures             // the first failure cancels the others, and each one is kept
)

func (o *outcome) open(parent context.Context, mode mode) {
	o.ctx, o.cancel = context.WithCancelCause(parent)
	o.mode = mode
}

// fail records the error of a task, and cancels the group if needed. If a Drain has given
// up before, fail returns the failures in err, because the owner can be gone.
func (o *outcome) fail(err error) (lost []error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	before := len(o.errs)
	o.record(err)
	if o.late {
		return slices.Clone(o.errs[before:])
	}
	return nil
}

// giveUp returns the result so far, for a Drain that gives up. Each failure is in it, or
// fail returns it later.
func (o *outcome) giveUp() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.late = true // in one step with the rest, so that no failure is in both or in none
	return o.combined()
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
	return o.combined()
}

// combined is the result, under the lock.
func (o *outcome) combined() error {
	errs := o.errs
	if o.cut != nil && (o.words || !slices.ContainsFunc(errs, o.tellsCut)) {
		errs = append([]error{o.cut}, errs...)
	}
	if len(errs) == 1 {
		return errs[0]
	}
	return errors.Join(errs...)
}

// tellsCut reports whether err, a failure, also says all that cut does.
func (o *outcome) tellsCut(err error) bool {
	return errors.Is(err, o.ctx.Err()) && core.Matches(err, context.Cause(o.ctx))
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
	kept := core.Split(err, o.knows)
	for _, e := range kept {
		o.keep(e, first, o.hasNewPanic(e))
	}
	if len(kept) == 0 {
		o.keepWords(err)
	}
}

// keepWords lets cut say what the first task did when the cancel came, as in "copy table
// users: context canceled". A task that never ran has nothing to say.
func (o *outcome) keepWords(err error) {
	if o.cut != nil && !o.words && !errors.Is(err, core.ErrNotStarted) && !core.SaysCancel(o.ctx, err) {
		o.cut, o.words = core.CanceledAs(o.ctx, err), true
	}
}

// keep records err, or a part of it. first says that no error came before, and
// fresh that err holds a new panic.
func (o *outcome) keep(err error, first, fresh bool) {
	if o.mode != firstFailure || fresh || first {
		o.errs = append(o.errs, err)
	}
	if o.mode != allFailures || fresh {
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
	o.ours = o.ours || o.ctx.Err() == nil
	o.cancel(err)
}

// halt cancels the group because its owner wants that, so the tasks that it cuts are no
// failure.
func (o *outcome) halt() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.ours = o.ours || o.ctx.Err() == nil
	o.cancel(nil)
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

// noteParent records that the context ended, unless the group itself did it.
func (o *outcome) noteParent() {
	if o.cut == nil && !o.ours && o.ctx.Err() != nil {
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
		o.errs = rest
		if !o.words || !core.SaysCancel(o.ctx, err) { // if not, the words of a task say more
			o.cut, o.words = core.CanceledAs(o.ctx, err), true
		}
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
