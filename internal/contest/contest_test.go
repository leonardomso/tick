package contest_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/guard"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/contest"
	"github.com/leonardomso/tick/internal/core"
)

// The public names cannot end a context between the last copy and Result, so
// this test uses the contest itself.
func TestCancelAfterTheLastCopy(t *testing.T) {
	// run starts a contest of copies that run one after the other, and returns its result.
	run := func(ctx context.Context, between func(), copies ...func(context.Context) (int, error)) error {
		c := contest.Open[int](ctx, "c")
		defer c.Close()
		for i, f := range copies {
			c.Go(i, 1, f)
			synctest.Wait()
			between()
		}
		_, err := c.Result()
		return err
	}
	nothing := func() {}

	check.Bubble(t, "cut nothing, so it is not in the error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		err := run(ctx, cancel, check.Failure(check.ErrBoom))
		check.Is(t, err, check.ErrBoom)
		check.NotIs(t, err, context.Canceled)
	})

	check.Bubble(t, "cut a copy that failed after it", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		err := run(ctx, nothing, func(context.Context) (int, error) { cancel(); return 0, check.ErrBoom })
		check.Is(t, err, check.ErrBoom)
		check.Is(t, err, context.Canceled)
	})

	check.Bubble(t, "cut a copy that never started", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		err := run(ctx, cancel, check.Failure(check.ErrBoom),
			func(context.Context) (int, error) { t.Error("a copy began after the cancel"); return 0, nil })
		check.Is(t, err, check.ErrBoom)
		check.Is(t, err, context.Canceled)
		check.NotIs(t, err, core.ErrNotStarted)
	})

	check.Bubble(t, "a cause is in the error too", func(t *testing.T) {
		cause := errors.New("stop")
		ctx, cancel := context.WithCancelCause(t.Context())
		err := run(ctx, nothing, func(ctx context.Context) (int, error) { cancel(cause); return 0, ctx.Err() })
		check.Is(t, err, context.Canceled)
		check.Is(t, err, cause)
	})
}

// The end of the contest and a copy that leaves come at the same moment. Both wake
// the caller, and only one of them may count.
func TestResultWaitsForAllCopies(t *testing.T) {
	check.Bubble(t, "a loser runs long after the winner", func(t *testing.T) {
		start := time.Now()
		got, err := tick.Race(t.Context(), 2, "r", check.After(time.Second),
			func(context.Context) (int, error) { time.Sleep(time.Minute); return 0, check.ErrBoom }, check.Value(1))
		check.Nil(t, err)
		if got != 1 {
			t.Errorf("got %d, want 1", got)
		}
		check.Elapsed(t, start, time.Minute)
	})
}

// brokenError is an error of a user with a bug in one of its methods.
type brokenError struct{ method string }

func (e *brokenError) fail(method string) {
	if e.method == method {
		panic("broken " + method)
	}
}

func (e *brokenError) Error() string { e.fail("Error"); return "broken" }
func (e *brokenError) Unwrap() error { e.fail("Unwrap"); return nil }
func (e *brokenError) Is(error) bool { e.fail("Is"); return false }

// Such a panic once kept the lock of the contest, so Hedge did not return.
func TestErrorWhoseMethodPanics(t *testing.T) {
	for _, method := range []string{"Unwrap", "Is"} {
		check.Bubble(t, method+" in a Race", func(t *testing.T) {
			_, err := tick.Race(t.Context(), 2, "r", check.UntilCanceled, check.Failure(&brokenError{method}))
			check.PanicError(t, err, "r[1]", "broken "+method)
		})
		check.Bubble(t, method+" in the first copy of a Hedge", func(t *testing.T) {
			_, err := guard.Hedge(time.Second, 2, check.Failure(&brokenError{method}))(t.Context())
			check.PanicError(t, err, "Hedge[0]", "broken "+method)
		})
		check.Bubble(t, method+" in a loser is reported", func(t *testing.T) {
			var r check.Reports
			got, err := tick.Race(tick.WithHook(t.Context(), r.Hook()), 2, "r", check.After(time.Second),
				func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, &brokenError{method} })
			check.Nil(t, err)
			if got != 1 || r.Count() != 1 {
				t.Fatalf("got %d, and %d reports", got, r.Count())
			}
		})
		check.Bubble(t, method+" in the cause of the caller leaves no task behind", func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			running := 0
			defer func() {
				_ = recover() // the cause is an error of the caller, so it may panic there
				if running != 0 {
					t.Errorf("%d tasks still run", running)
				}
			}()
			_, err := tick.Race(ctx, 1, "r", func(context.Context) (int, error) {
				running++
				defer func() { running-- }()
				cancel(&brokenError{method})
				time.Sleep(time.Second)
				return 0, check.ErrBoom
			}, check.Value(1))
			if err == nil {
				t.Error("a canceled race has no error")
			}
		})
	}
	check.Bubble(t, "Error is no reason to fail", func(t *testing.T) {
		broken := &brokenError{"Error"}
		_, err := tick.Race(t.Context(), 2, "r", check.Failure(broken), check.Failure(check.ErrBoom))
		check.Is(t, err, broken)
		check.Is(t, err, check.ErrBoom)
	})
}

// fieldError has a type that Go can compare, but its value can hold a slice.
type fieldError struct{ v any }

func (fieldError) Error() string { return "field" }

func TestCauseThatCannotBeCompared(t *testing.T) {
	check.Bubble(t, "Race", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		_, err := tick.Race(ctx, 1, "r", func(ctx context.Context) (int, error) {
			cancel(fieldError{[]int{1}})
			return 0, errors.Join(ctx.Err(), context.Cause(ctx))
		}, check.Value(1))
		check.Is(t, err, context.Canceled)
		if _, ok := errors.AsType[fieldError](err); !ok {
			t.Fatalf("got %v", err)
		}
	})
}
