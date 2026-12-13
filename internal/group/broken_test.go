package group_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

// fieldError has a type that Go can compare, but its value can hold a slice. Then
// == panics, and so does errors.Is.
type fieldError struct{ v any }

func (fieldError) Error() string { return "field" }

// The second task returns the error that canceled the group. To find that out, tick
// compares the two.
func TestErrorWithAFieldThatCannotBeCompared(t *testing.T) {
	want := fieldError{[]int{1}}
	for name, run := range map[string]func(context.Context, tick.Limit, func(context.Context, *tick.Group) (int, error)) (int, error){
		"Run": tick.Run[int], "RunAll": tick.RunAll[int],
	} {
		check.Bubble(t, name, func(t *testing.T) {
			_, err := run(t.Context(), 2, func(_ context.Context, g *tick.Group) (int, error) {
				first := g.Go("first", check.Failure(want))
				second := g.Go("second", func(context.Context) (int, error) { return first.Wait() })
				return second.Wait()
			})
			if _, ok := errors.AsType[fieldError](err); !ok {
				t.Fatalf("got %v", err)
			}
		})
		check.Bubble(t, name+" with such a cause", func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			_, err := run(ctx, 1, func(_ context.Context, g *tick.Group) (int, error) {
				task := g.Go("t", func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, context.Cause(ctx) })
				synctest.Wait()
				cancel(want)
				return task.Wait()
			})
			check.Is(t, err, context.Canceled)
			if _, ok := errors.AsType[fieldError](err); !ok {
				t.Fatalf("got %v", err)
			}
		})
	}
}

// brokenError is an error of a user with a bug in one of its methods.
type brokenError struct{ method string }

func (e *brokenError) fail(method string) {
	if e.method == method {
		panic("broken " + method)
	}
}

func (*brokenError) Error() string   { return "broken" }
func (e *brokenError) Unwrap() error { e.fail("Unwrap"); return nil }
func (e *brokenError) Is(error) bool { e.fail("Is"); return false }
func (e *brokenError) As(any) bool   { e.fail("As"); return false }

// On the goroutine of a worker, such a panic would end the program.
func TestErrorWhoseMethodPanics(t *testing.T) {
	for _, method := range []string{"Unwrap", "Is", "As"} {
		broken, value := fmt.Errorf("wrapped: %w", &brokenError{method}), "broken "+method
		check.Bubble(t, method+" is a panic of the task", func(t *testing.T) {
			_, err := tick.Run(t.Context(), 2, func(_ context.Context, g *tick.Group) (int, error) {
				g.Go("wait", check.UntilCanceled)
				return g.Go("bad", check.Failure(broken)).Wait()
			})
			check.PanicError(t, err, "bad", value)
		})
		check.Bubble(t, method+" is a panic of the body", func(t *testing.T) {
			_, err := tick.RunAll(t.Context(), 1, func(_ context.Context, g *tick.Group) (int, error) {
				g.Go("wait", check.UntilCanceled)
				return 0, broken
			})
			check.PanicError(t, err, "RunAll", value)
		})
		check.Bubble(t, method+" is a panic of the item", func(t *testing.T) {
			_, err := tick.Map(t.Context(), 1, "m", []int{1}, func(context.Context, int) (int, error) { return 0, broken })
			check.PanicError(t, err, "m[0]", value)
		})
		check.Bubble(t, method+" is a panic of the loop", func(t *testing.T) {
			_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (int, error) {
				tick.Loop(g, "l", tick.RestartPolicy{}, func(context.Context) error { return broken })
				return 0, nil
			})
			check.PanicError(t, err, "l", value)
		})
		check.Bubble(t, method+" is a panic of the cleanup", func(t *testing.T) {
			_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (int, error) {
				g.Cleanup("c", func(context.Context) error { return broken })
				return 0, nil
			})
			check.PanicError(t, err, "c", value)
		})
		check.Bubble(t, method+" in the cause of the caller is still a cancel", func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			_, err := tick.Run(ctx, 2, func(_ context.Context, g *tick.Group) (int, error) {
				g.Go("a", check.UntilCanceled)
				g.Go("b", func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, check.ErrBoom })
				synctest.Wait()
				cancel(broken)
				_, err := g.Go("late", check.Value(1)).Wait()
				return 0, err
			})
			check.Is(t, err, context.Canceled)
		})
	}
}
