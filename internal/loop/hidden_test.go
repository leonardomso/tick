package loop_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

// runLoop runs f in a loop that is alone in its group.
func runLoop(ctx context.Context, start string, policy tick.RestartPolicy, f func(context.Context) error) error {
	return repeat(ctx, starters()[start], policy, f)
}

// ErrStop ends a loop without an error only if the function returned nothing else.
func TestStopHidesNoError(t *testing.T) {
	boom := check.ErrBoom
	for _, tc := range []struct {
		name string
		err  error
		lost error // what Run must return, or nil for a normal end
	}{
		{"alone", tick.ErrStop, nil},
		{"with words", fmt.Errorf("queue is closed: %w", tick.ErrStop), nil},
		{"twice", errors.Join(tick.ErrStop, tick.ErrStop), nil},
		{"joined with nothing", errors.Join(nil, tick.ErrStop), nil},
		{"joined with a failure", errors.Join(tick.ErrStop, boom), boom},
		{"joined after a failure", errors.Join(boom, tick.ErrStop), boom},
		{"joined, with words", fmt.Errorf("last page: %w", errors.Join(tick.ErrStop, boom)), boom},
		{"joined, deep inside", errors.Join(fmt.Errorf("a: %w", errors.Join(io.EOF, fmt.Errorf("b: %w", tick.ErrStop))), nil), io.EOF},
		{"in one error with a failure", fmt.Errorf("%w: %w", tick.ErrStop, boom), boom},
		{"in one error after a failure", fmt.Errorf("%w: %w", boom, tick.ErrStop), boom},
		{"in one error, with words", fmt.Errorf("last page: %w", fmt.Errorf("%w: %w", boom, tick.ErrStop)), boom},
		{"joined with a cancel of something else", errors.Join(tick.ErrStop, context.Canceled), context.Canceled},
	} {
		for start := range starters() {
			check.Bubble(t, start+" "+tc.name, func(t *testing.T) {
				calls := 0
				err := runLoop(t.Context(), start, tick.RestartPolicy{MaxPanics: 3}, func(context.Context) error { calls++; return tc.err })
				if tc.lost == nil {
					check.Nil(t, err)
				} else {
					check.Is(t, err, tc.lost)
				}
				if calls != 1 {
					t.Fatalf("called %d times after ErrStop", calls)
				}
			})
		}
	}
}

func TestStopKeepsTheWordsOfAFailure(t *testing.T) {
	check.Bubble(t, "the text", func(t *testing.T) {
		err := runLoop(t.Context(), "Loop", tick.RestartPolicy{}, func(context.Context) error {
			return fmt.Errorf("last page: %w", errors.Join(tick.ErrStop, check.ErrBoom))
		})
		if want := "last page: tick: stop the loop\nboom"; err == nil || err.Error() != want {
			t.Fatalf("got %v, want %q", err, want)
		}
	})
}

// nested runs two tasks: one ends the loop, and the other one panics after its cancel.
func nested(ctx context.Context) error {
	_, err := tick.Run(ctx, 2, func(_ context.Context, g *tick.Group) (check.None, error) {
		g.Go("bug", func(ctx context.Context) (check.None, error) { <-ctx.Done(); panic("bug") })
		g.Go("stop", func(context.Context) (check.None, error) { return check.None{}, tick.ErrStop })
		return check.None{}, nil
	})
	return err
}

// A panic beside ErrStop is as loud as each other one, and the loop still stops.
func TestStopHidesNoPanic(t *testing.T) {
	for start := range starters() {
		check.Bubble(t, start+" without a budget returns it", func(t *testing.T) {
			var r check.Reports
			err := runLoop(tick.WithHook(t.Context(), r.Hook()), start, tick.RestartPolicy{}, nested)
			check.PanicError(t, err, "bug", "bug")
			if r.Count() != 0 {
				t.Fatalf("reported %d times too", r.Count())
			}
		})
		check.Bubble(t, start+" with a budget reports it and stops", func(t *testing.T) {
			var r check.Reports
			calls := 0
			err := runLoop(tick.WithHook(t.Context(), r.Hook()), start, tick.RestartPolicy{MaxPanics: 5}, func(ctx context.Context) error {
				calls++
				return nested(ctx)
			})
			check.Nil(t, err)
			if r.Count() != 1 || calls != 1 {
				t.Fatalf("%d reports and %d calls, want 1 and 1", r.Count(), calls)
			}
		})
	}
}

// The task that waits for the task with ErrStop gets an error that says both "not started"
// and "stop". That is one reason, and not a failure.
func TestStopOfANestedGroupIsANormalEnd(t *testing.T) {
	for name, body := range map[string]func(g *tick.Group) error{
		"the body ignores it": func(*tick.Group) error { return nil },
		"the body returns a task that never ran": func(g *tick.Group) error {
			synctest.Wait()
			_, err := g.Go("late", check.Value(1)).Wait()
			return err
		},
		"the body returns a canceled task": func(g *tick.Group) error {
			_, err := g.Go("waits", func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, context.Cause(ctx) }).Wait()
			return err
		},
	} {
		check.Bubble(t, name, func(t *testing.T) {
			check.Nil(t, runLoop(t.Context(), "Loop", tick.RestartPolicy{}, func(ctx context.Context) error {
				_, err := tick.Run(ctx, 3, func(_ context.Context, g *tick.Group) (check.None, error) {
					g.Go("stop", func(context.Context) (check.None, error) { return check.None{}, tick.ErrStop })
					return check.None{}, body(g)
				})
				return err
			}))
		})
	}
}

// A cancel ends a loop without an error only if the function returned nothing else.
func TestCancelHidesNoError(t *testing.T) {
	boom := check.ErrBoom
	reason := errors.New("new version")
	for _, tc := range []struct {
		name string
		err  func(ctx context.Context) error
		lost error
	}{
		{"nothing", func(context.Context) error { return nil }, nil},
		{"the cancel", context.Context.Err, nil},
		{"the cause", context.Cause, nil},
		{"the cancel with words", func(ctx context.Context) error { return fmt.Errorf("read: %w", ctx.Err()) }, nil},
		{"the cancel and its cause", func(ctx context.Context) error { return fmt.Errorf("%w: %w", ctx.Err(), context.Cause(ctx)) }, nil},
		{"the cancel and ErrStop", func(ctx context.Context) error { return errors.Join(ctx.Err(), tick.ErrStop) }, nil},
		{"a failure", func(context.Context) error { return boom }, boom},
		{"the cancel joined with a failure", func(ctx context.Context) error { return errors.Join(ctx.Err(), boom) }, boom},
		{"the cause joined with a failure", func(ctx context.Context) error { return errors.Join(boom, context.Cause(ctx)) }, boom},
		{"in one error with a failure", func(ctx context.Context) error { return fmt.Errorf("%w: %w", boom, ctx.Err()) }, boom},
		{"the cancel, ErrStop and a failure", func(ctx context.Context) error { return errors.Join(ctx.Err(), tick.ErrStop, boom) }, boom},
	} {
		for start := range starters() {
			check.Bubble(t, start+" returns "+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithCancelCause(t.Context())
				time.AfterFunc(time.Minute, func() { cancel(reason) })
				err := runLoop(ctx, start, tick.RestartPolicy{}, func(ctx context.Context) error { <-ctx.Done(); return tc.err(ctx) })
				if tc.lost == nil {
					check.Nil(t, err)
					return
				}
				check.Is(t, err, tc.lost)
				check.Is(t, err, context.Canceled) // and the loop was cut
				check.Is(t, err, reason)
			})
		}
	}
}
