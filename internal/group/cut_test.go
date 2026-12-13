package group_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

// errReason is the cause of a cancel.
var errReason = errors.New("new version")

// grouper is tick.Run, or a function like it.
type grouper func(context.Context, tick.Limit, func(context.Context, *tick.Group) (int, error)) (int, error)

var groupers = map[string]grouper{ //nolint:gochecknoglobals // a table
	"Run":    tick.Run[int],
	"RunAll": tick.RunAll[int],
}

// cutTasks runs one task for each function. The context ends when all of them wait for
// its end, and then they go on one after the other.
func cutTasks(t *testing.T, run string, ends ...func(ctx context.Context) error) error {
	t.Helper()
	ctx, cancel := context.WithCancelCause(t.Context())
	_, err := groupers[run](ctx, tick.NoLimit, func(_ context.Context, g *tick.Group) (int, error) {
		for i, end := range ends {
			g.Go("t", func(ctx context.Context) (int, error) {
				<-ctx.Done()
				time.Sleep(time.Duration(i) * time.Second)
				return 0, end(ctx)
			})
		}
		synctest.Wait()
		cancel(errReason)
		return 0, nil
	})
	return err
}

// The error of a task that a cancel ended can say more than the cancel. Run keeps it.
func TestCancelKeepsWhatATaskSays(t *testing.T) {
	plain := context.Context.Err
	words := func(ctx context.Context) error { return fmt.Errorf("copy table runs: %w", ctx.Err()) }
	later := func(ctx context.Context) error { return fmt.Errorf("copy table logs: %w", ctx.Err()) }
	cause := func(ctx context.Context) error { return fmt.Errorf("copy table runs: %w", context.Cause(ctx)) }
	both := func(ctx context.Context) error { return fmt.Errorf("%w: %w", check.ErrBoom, ctx.Err()) }
	joined := func(ctx context.Context) error { return errors.Join(ctx.Err(), check.ErrBoom) }
	type ends = []func(context.Context) error
	for _, tc := range []struct {
		name  string
		tasks ends
		boom  bool
		want  string
	}{
		{"only the cancel", ends{plain, plain}, false, "context canceled: new version"},
		{"words", ends{words}, false, "copy table runs: context canceled: new version"},
		{"words around the cause", ends{cause}, false, "copy table runs: new version: context canceled"},
		{"words after a task without words", ends{plain, words}, false, "copy table runs: context canceled: new version"},
		{"the first words", ends{words, plain, later}, false, "copy table runs: context canceled: new version"},
		{"a failure in one error with the cancel", ends{both}, true, "boom: context canceled"},
		{"that failure after a task without words", ends{plain, both}, true, "boom: context canceled"},
		{"that failure after a task with words", ends{words, both}, true, "copy table runs: context canceled: new version"},
		{"a failure joined with the cancel", ends{joined}, true, "boom"},
	} {
		for run := range groupers {
			check.Bubble(t, run+" "+tc.name, func(t *testing.T) {
				err := cutTasks(t, run, tc.tasks...)
				check.Is(t, err, context.Canceled)
				check.Is(t, err, errReason)
				check.NotIs(t, err, tick.ErrNotStarted)
				if errors.Is(err, check.ErrBoom) != tc.boom {
					t.Fatalf("got %q. Has it the failure? Want %v", err, tc.boom)
				}
				if !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("got %q, want it to contain %q", err, tc.want)
				}
			})
		}
	}
}

// RunAll returns every failure, also those in one error with the cancel.
func TestCancelKeepsEachFailureOfRunAll(t *testing.T) {
	check.Bubble(t, "three of them", func(t *testing.T) {
		a, b, c := errors.New("a"), errors.New("b"), errors.New("c")
		err := cutTasks(t, "RunAll",
			func(ctx context.Context) error { return fmt.Errorf("%w: %w", a, ctx.Err()) },
			func(ctx context.Context) error { return fmt.Errorf("%w: %w", ctx.Err(), b) },
			func(ctx context.Context) error { return errors.Join(ctx.Err(), c) })
		for _, want := range []error{a, b, c, context.Canceled, errReason} {
			check.Is(t, err, want)
		}
	})
}

// A task that never ran has nothing to say. Its error must not take the place of the
// cancel, because the error of Run would then say that no work was done.
func TestCancelOfATaskThatNeverRan(t *testing.T) {
	check.Bubble(t, "does not match ErrNotStarted", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		_, err := tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (int, error) {
			g.Go("cancels", func(context.Context) (int, error) { cancel(); return 1, nil })
			synctest.Wait()
			g.Go("late", check.Value(1))
			return 0, nil
		})
		check.Is(t, err, context.Canceled)
		check.NotIs(t, err, tick.ErrNotStarted)
	})
}

// The body often returns ctx.Err() after a cancel. This must not hide the words of a task.
func TestBodyWithoutWordsKeepsThoseOfATask(t *testing.T) {
	for run := range groupers {
		check.Bubble(t, run, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			_, err := groupers[run](ctx, 2, func(ctx context.Context, g *tick.Group) (int, error) {
				g.Go("t", func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, fmt.Errorf("copy: %w", ctx.Err()) })
				synctest.Wait()
				cancel()
				synctest.Wait()
				return 0, ctx.Err()
			})
			if want := "copy: context canceled"; err == nil || err.Error() != want {
				t.Fatalf("got %v, want %q", err, want)
			}
			check.Is(t, err, context.Canceled)
		})
	}
}

// A failure of a task, and not a cancel from outside, ended the group. An echo of it is
// still no news.
func TestFailureIsNotRepeatedByItsEcho(t *testing.T) {
	check.Bubble(t, "Run returns the failure itself", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 2, func(_ context.Context, g *tick.Group) (int, error) {
			g.Go("waits", func(ctx context.Context) (int, error) {
				<-ctx.Done()
				return 0, fmt.Errorf("copy: %w", context.Cause(ctx))
			})
			g.Go("fails", check.Failure(check.ErrBoom))
			return 0, nil
		})
		if err != check.ErrBoom {
			t.Fatalf("got %v", err)
		}
	})
}

// A failure can say all that the cancel says. The error must not say the cancel twice.
func TestFailureThatSaysTheCancelStandsAlone(t *testing.T) {
	for run := range groupers {
		check.Bubble(t, run, func(t *testing.T) {
			err := cutTasks(t, run, func(ctx context.Context) error {
				return fmt.Errorf("%w: %w: %w", check.ErrBoom, ctx.Err(), context.Cause(ctx))
			})
			if want := "boom: context canceled: new version"; err == nil || err.Error() != want {
				t.Fatalf("got %v, want %q", err, want)
			}
		})
	}
}
