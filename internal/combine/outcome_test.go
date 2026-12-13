package combine_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

// outcomeRun is tick.Run, or a function like it.
type outcomeRun func(context.Context, tick.Limit, func(context.Context, *tick.Group) (int, error)) (int, error)

// outcomeScope is a scope with the shape of [tick.Run].
func outcomeScope(ctx context.Context, limit tick.Limit, f func(context.Context, *tick.Group) (int, error)) (int, error) {
	s := tick.Open(ctx, limit)
	n, _ := f(s.Context(), s.Group())
	return n, s.Close(context.Background())
}

// TestNoFailureIsHidden tries each way to put a failure in one error with the end of the
// context or with ErrStop, in each place where tick looks at an error. models/outcome has
// the same promises.
func TestNoFailureIsHidden(t *testing.T) {
	errFlush := errors.New("flush failed")
	shapes := map[string]func(reason error) error{
		"alone":          func(error) error { return errFlush },
		"joined first":   func(reason error) error { return errors.Join(errFlush, reason) },
		"joined last":    func(reason error) error { return errors.Join(reason, errFlush) },
		"two %w":         func(reason error) error { return fmt.Errorf("%w: %w", errFlush, reason) },
		"two %w, turned": func(reason error) error { return fmt.Errorf("%w: %w", reason, errFlush) },
		"wrapped join":   func(reason error) error { return fmt.Errorf("worker 3: %w", errors.Join(reason, errFlush)) },
		"deep": func(reason error) error {
			return errors.Join(reason, fmt.Errorf("a: %w", errors.Join(reason, errFlush)))
		},
	}
	runs := map[string]outcomeRun{"Run": tick.Run[int], "RunAll": tick.RunAll[int], "RunJoin": tick.RunJoin[int], "Open": outcomeScope}
	starts := map[string]func(g *tick.Group, f func(context.Context) error){
		"Go": func(g *tick.Group, f func(context.Context) error) {
			g.Go("work", func(ctx context.Context) (int, error) { return 0, f(ctx) })
		},
		"Loop": func(g *tick.Group, f func(context.Context) error) { tick.Loop(g, "work", tick.RestartPolicy{}, f) },
		"Every": func(g *tick.Group, f func(context.Context) error) {
			tick.Every(g, "work", 1e9, tick.RestartPolicy{}, f)
		},
	}
	for shapeName, shape := range shapes {
		for runName, run := range runs {
			for startName, start := range starts {
				name := fmt.Sprintf("%s in %s of %s", shapeName, startName, runName)
				check.Bubble(t, name+" after a cancel", func(t *testing.T) {
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					_, err := run(ctx, 2, func(_ context.Context, g *tick.Group) (int, error) {
						start(g, func(ctx context.Context) error { <-ctx.Done(); return shape(ctx.Err()) })
						synctest.Wait()
						cancel()
						return 0, nil
					})
					check.Is(t, err, errFlush)
				})
				if startName == "Go" {
					continue
				}
				check.Bubble(t, name+" with ErrStop", func(t *testing.T) {
					_, err := run(t.Context(), 2, func(_ context.Context, g *tick.Group) (int, error) {
						start(g, func(context.Context) error { return shape(tick.ErrStop) })
						return 0, nil
					})
					check.Is(t, err, errFlush)
				})
			}
		}
	}
}

// TestPlainReasonIsNoFailure is the other side: words around the end of the context are
// not a failure of a loop or of the owner of a scope.
func TestPlainReasonIsNoFailure(t *testing.T) {
	words := func(ctx context.Context) error { <-ctx.Done(); return fmt.Errorf("copy table runs: %w", ctx.Err()) }
	check.Bubble(t, "a loop", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		_, err := tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (int, error) {
			tick.Loop(g, "work", tick.RestartPolicy{}, words)
			synctest.Wait()
			cancel()
			return 0, nil
		})
		check.Nil(t, err)
	})
	check.Bubble(t, "the owner of a scope", func(t *testing.T) {
		s := tick.Open(t.Context(), 1)
		s.Go("work", func(ctx context.Context) (int, error) { return 0, words(ctx) })
		synctest.Wait()
		s.Cancel()
		check.Nil(t, s.Close(t.Context()))
	})
	check.Bubble(t, "Run keeps the words of a task", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		_, err := tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (int, error) {
			g.Go("work", func(ctx context.Context) (int, error) { return 0, words(ctx) })
			synctest.Wait()
			cancel()
			return 0, nil
		})
		check.Is(t, err, context.Canceled)
		if err.Error() != "copy table runs: context canceled" {
			t.Fatalf("got %q", err)
		}
	})
}
