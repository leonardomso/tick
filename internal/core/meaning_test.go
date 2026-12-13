package core_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/core"
)

// valueError can hold a value that Go cannot compare.
type valueError struct{ v any }

func (valueError) Error() string { return "value" }

// panicked returns the PanicError of a task with the name task.
func panicked(task string) error {
	var err error
	var none int
	core.Exec(context.Background(), nil, task, core.Single, check.Panicking("p"), &none, &err)
	return err
}

func TestMeaningOf(t *testing.T) {
	reason, p, other := errors.New("reason"), panicked("p"), panicked("other")
	refusal := core.NotStarted("t", errors.New("full"))
	odd := valueError{[]int{1}}
	var (
		alive         = context.Background()
		canceled      = endedWith(context.Canceled)
		withReason    = endedWith(reason)
		withPanic     = endedWith(p)
		withWrapped   = endedWith(fmt.Errorf("group: %w", p))
		withOdd       = endedWith(odd)
		past, release = context.WithTimeout(alive, 0)
	)
	defer release()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		err  error
		want core.Meaning
	}{
		{"nil", alive, nil, core.Success},
		{"nil after the end", canceled, nil, core.Success},
		{"an error", alive, check.ErrBoom, core.Failure},
		{"an error after the end", canceled, check.ErrBoom, core.Failure},
		{"Goexit", canceled, core.ErrGoexit, core.Failure},

		{"a cancel", canceled, context.Canceled, core.Echo},
		{"a cancel, wrapped", canceled, fmt.Errorf("read: %w", context.Canceled), core.Echo},
		{"a cancel, joined with an error", canceled, errors.Join(context.Canceled, check.ErrBoom), core.Echo},
		{"a cancel of something else", alive, context.Canceled, core.Failure},
		{"the other error of a context", canceled, context.DeadlineExceeded, core.Failure},
		{"a deadline", past, context.DeadlineExceeded, core.Echo},
		{"the cause", withReason, reason, core.Echo},
		{"the cancel with a cause", withReason, core.Canceled(withReason), core.Echo},
		{"a cause that cannot be compared", withOdd, odd, core.Failure},
		{"a cancel with such a cause", withOdd, core.Canceled(withOdd), core.Echo},

		{"work that never ran", alive, refusal, core.NeverRan},
		{"work that never ran, after the end", canceled, refusal, core.NeverRan},
		{"work that never ran because of the end", canceled, core.NotStarted("t", context.Canceled), core.Echo},
		{"work that ran in part", alive, core.MarkRan(true, refusal), core.Failure},

		{"a panic", alive, p, core.NewPanic},
		{"a panic after the end", canceled, p, core.NewPanic},
		{"a panic with a cancel", canceled, errors.Join(context.Canceled, p), core.NewPanic},
		{"a panic as the reason not to run", alive, core.NotStarted("t", p), core.NewPanic},
		{"a panic in work that ran in part", alive, core.MarkRan(true, core.NotStarted("t", p)), core.NewPanic},
		{"the panic that canceled", withPanic, p, core.Echo},
		{"the panic in the cause that canceled", withWrapped, p, core.Echo},
		{"the panic that canceled, with an error", withWrapped, errors.Join(check.ErrBoom, p), core.Echo},
		{"the panic that canceled, with a new one", withPanic, errors.Join(p, other), core.NewPanic},
		{"another panic than the one that canceled", withPanic, other, core.NewPanic},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := core.MeaningOf(tc.ctx, tc.err); got != tc.want {
				t.Errorf("got %d, want %d", got, tc.want)
			}
		})
	}
}

// endedWith returns a context that has ended with cause.
func endedWith(cause error) context.Context {
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(cause)
	return ctx
}

func TestSplit(t *testing.T) {
	a, b, fetch := errors.New("a"), errors.New("b"), errors.New("fetch")
	ctx := endedWith(errors.New("reason"))
	cancel := core.Canceled(ctx)
	isEcho := func(err error) bool { return core.MeaningOf(ctx, err) == core.Echo }
	wrapped := fmt.Errorf("nested: %w", errors.Join(cancel, a))
	ran := core.MarkRan(true, errors.Join(cancel, core.ErrNotStarted, a))
	classified := fmt.Errorf("%w: %w", fetch, cancel)
	turned := fmt.Errorf("%w: %w", context.Canceled, fetch)
	wrappedFacts := fmt.Errorf("read: %w", classified)
	for _, tc := range []struct {
		name string
		err  error
		want []error
	}{
		{"a failure", a, []error{a}},
		{"failures", errors.Join(a, b), []error{errors.Join(a, b)}},
		{"a cancel", cancel, nil},
		{"a cancel, wrapped", fmt.Errorf("read: %w", cancel), nil},
		{"a cancel with a cause that cannot be compared", core.Canceled(endedWith(valueError{[]int{1}})), nil},
		{"cancels", errors.Join(cancel, cancel, context.Canceled), nil},
		{"a cancel and failures", errors.Join(cancel, a, b), []error{a, b}},
		{"a list in a list", errors.Join(cancel, errors.Join(b, cancel), a), []error{b, a}},
		{"a list that is wrapped", wrapped, []error{wrapped}},
		{"a list that is wrapped, in a list", errors.Join(wrapped, cancel, a), []error{wrapped, a}},
		{"a list of cancels that is wrapped", fmt.Errorf("nested: %w", errors.Join(cancel, cancel)), nil},
		{"one error with a failure and a cancel", classified, []error{classified}},
		{"one error with a cancel and a failure", turned, []error{turned}},
		{"that error, wrapped and in a list", errors.Join(cancel, wrappedFacts), []error{wrappedFacts}},
		{"one error with two reasons", fmt.Errorf("%w: %w", context.DeadlineExceeded, cancel), nil},
		{"work that never ran because of the cancel", core.NotStarted("t", cancel), nil},
		{"work that never ran because of a failure and the cancel", core.NotStarted("t", classified), []error{core.NotStarted("t", classified)}},
		{"a cancel with what a failure said about it", core.CanceledAs(ctx, turned), []error{core.CanceledAs(ctx, turned)}},
		{"work that ran in part", ran, []error{ran}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := core.Split(tc.err, isEcho)
			if !slices.EqualFunc(got, tc.want, func(x, y error) bool { return x.Error() == y.Error() }) {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}
}

// isPanicsError has a method Is with a bug.
type isPanicsError struct{}

func (isPanicsError) Error() string { return "broken" }
func (isPanicsError) Is(error) bool { panic("broken Is") }

func TestExecCallsEachMethodOfAnError(t *testing.T) {
	for name, first := range map[string]error{
		"alone":                      nil,
		"behind work that never ran": core.ErrNotStarted,
		"behind a canceled refusal":  core.NotStarted("t", context.Canceled),
	} {
		t.Run(name, func(t *testing.T) {
			var err error
			var none int
			core.Exec(t.Context(), nil, "t", core.Single, check.Failure(errors.Join(first, isPanicsError{})), &none, &err)
			check.PanicError(t, err, "t", "broken Is")
		})
	}
}
