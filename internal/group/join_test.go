package group_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

var errLate = errors.New("flush failed")

func TestRunJoin(t *testing.T) {
	// failAfterCancel fails for a reason of its own when the context ends.
	failAfterCancel := func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, errLate }
	check.Bubble(t, "returns every failure, the first one first", func(t *testing.T) {
		_, err := tick.RunJoin(t.Context(), 3, func(_ context.Context, g *tick.Group) (tick.None, error) {
			g.Go("late", failAfterCancel)
			g.Go("canceled", check.UntilCanceled)
			synctest.Wait()
			g.Go("first", check.Failure(check.ErrBoom))
			return tick.None{}, nil
		})
		list, ok := err.(interface{ Unwrap() []error })
		if !ok || len(list.Unwrap()) != 2 || list.Unwrap()[0] != check.ErrBoom || list.Unwrap()[1] != errLate {
			t.Fatalf("got %v", err)
		}
		check.NotIs(t, err, context.Canceled)
	})
	check.Bubble(t, "Run returns only the first", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 3, func(_ context.Context, g *tick.Group) (tick.None, error) {
			g.Go("late", failAfterCancel)
			synctest.Wait()
			g.Go("first", check.Failure(check.ErrBoom))
			return tick.None{}, nil
		})
		check.Is(t, err, check.ErrBoom)
		check.NotIs(t, err, errLate)
	})
	check.Bubble(t, "a failure cancels the tasks that wait for the limit", func(t *testing.T) {
		ran := false
		_, err := tick.RunJoin(t.Context(), 1, func(_ context.Context, g *tick.Group) (tick.None, error) {
			g.Go("first", check.Failure(check.ErrBoom))
			_, err := g.Go("second", func(context.Context) (int, error) { ran = true; return 0, nil }).Wait()
			check.Is(t, err, tick.ErrNotStarted)
			return tick.None{}, nil
		})
		check.Is(t, err, check.ErrBoom)
		if ran || errors.Is(err, tick.ErrNotStarted) {
			t.Fatalf("ran %v, error %v", ran, err)
		}
	})
	check.Bubble(t, "the error of f and a panic are in the list", func(t *testing.T) {
		_, err := tick.RunJoin(t.Context(), 2, func(ctx context.Context, g *tick.Group) (tick.None, error) {
			g.Go("bad", check.Panicking("oops"))
			<-ctx.Done()
			return tick.None{}, errLate
		})
		check.Is(t, err, errLate)
		check.PanicError(t, err, "bad", "oops")
	})
	check.Bubble(t, "a panic of f has the name of the function", func(t *testing.T) {
		_, err := tick.RunJoin(t.Context(), 1, func(context.Context, *tick.Group) (int, error) { panic("f") })
		check.PanicError(t, err, "RunJoin", "f")
	})
	check.Bubble(t, "the end of the parent is an error once", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		_, err := tick.RunJoin(ctx, 2, func(_ context.Context, g *tick.Group) (tick.None, error) {
			g.Go("a", check.UntilCanceled)
			g.Go("b", failAfterCancel)
			synctest.Wait()
			cancel()
			return tick.None{}, nil
		})
		check.Is(t, err, context.Canceled)
		check.Is(t, err, errLate)
	})
	check.Panics(t, func() {
		_, _ = tick.RunJoin(t.Context(), 0, func(context.Context, *tick.Group) (int, error) { return 0, nil })
	})
}
