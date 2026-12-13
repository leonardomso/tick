package group_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

// listError is an error that cannot be compared with ==, as those of some
// validation packages.
type listError []error

func (e listError) Error() string   { return fmt.Sprint([]error(e)) }
func (e listError) Unwrap() []error { return e }

// likeError does not show what it holds. It only has a method Is.
type likeError struct{ error }

func (e likeError) Is(target error) bool { return errors.Is(e.error, target) }

// The body of RunAll often returns errors of its tasks again. RunAll must return
// each failure once, also if two tasks fail with the same value.
func TestRunAllReturnsEachErrorOnce(t *testing.T) {
	a, b := errors.New("[a]"), errors.New("[b]")
	list := listError{a}
	refused := fmt.Errorf("[refused]: %w", tick.ErrNotStarted)
	for _, tc := range []struct {
		name  string
		tasks []error
		body  func(errs []error) error
		want  string // the marks in the error, sorted by name
	}{
		{"one of two equal errors", []error{a, a}, func(e []error) error { return e[0] }, "a2"},
		{"one of two equal errors, wrapped", []error{a, a}, func(e []error) error { return fmt.Errorf("body: %w", e[0]) }, "a2"},
		{"all of them, joined", []error{a, a}, errorsJoin, "a2"},
		{"all of them, joined and wrapped", []error{a, a, b}, func(e []error) error { return fmt.Errorf("body: %w", errors.Join(e...)) }, "a2 b1"},
		{"two of three equal errors", []error{a, a, a}, func(e []error) error { return errors.Join(e[:2]...) }, "a3"},
		{"all of three equal errors", []error{a, a, a}, errorsJoin, "a3"},
		{"one that a nested group has too", []error{errors.Join(a, b), a}, func(e []error) error { return e[0] }, "a2 b1"},
		{"one that another task wraps", []error{a, fmt.Errorf("again: %w", a)}, func(e []error) error { return e[1] }, "a2"},
		{"equal errors that cannot be compared", []error{list, b, list}, errorsJoin, "a2 b1"},
		{"an error of its own", []error{a, a}, func([]error) error { return b }, "a2 b1"},
		{"its own error and all the others", []error{a, a}, func(e []error) error { return errors.Join(append(e, b)...) }, "a2 b1"},
		{"errors that cannot be compared", []error{list, list}, func(e []error) error { return e[0] }, "a2"},
		{"an error that only has a method Is", []error{a, b}, func(e []error) error { return likeError{errors.Join(e...)} }, "a1 b1"},
		{"a task that something refused", []error{refused}, func(e []error) error { return e[0] }, "refused1"},
		{"a refused task, wrapped", []error{refused, a}, func(e []error) error { return fmt.Errorf("body: %w", errors.Join(e...)) }, "a1 refused1"},
		{"its own refusal with an error of a task", []error{a}, func(e []error) error { return errors.Join(e[0], refused) }, "a1 refused1"},
		{"nil", []error{a, a}, func([]error) error { return nil }, "a2"},
	} {
		for _, others := range []int{0, 100} { // tick searches in a long list in another way
			check.Bubble(t, fmt.Sprintf("%s, and %d others", tc.name, others), func(t *testing.T) {
				_, err := tick.RunAll(t.Context(), 4, func(_ context.Context, g *tick.Group) (int, error) {
					var tasks []*tick.Task[int]
					for i, e := range tc.tasks {
						if i > 0 {
							for range others {
								g.Go("other", check.Failure(errors.New("other")))
							}
						}
						tasks = append(tasks, g.Go("t", check.Failure(e)))
					}
					var errs []error
					for _, task := range tasks {
						_, err := task.Wait()
						errs = append(errs, err)
					}
					return 0, tc.body(errs)
				})
				if got := marks(err); got != tc.want {
					t.Fatalf("got %s, want %s: %q", got, tc.want, err)
				}
			})
		}
	}
}

func errorsJoin(errs []error) error { return errors.Join(errs...) }

// marks counts the marks [a], [b] and [refused] in the text of err.
func marks(err error) string {
	var parts []string
	for _, m := range []string{"a", "b", "refused"} {
		if n := strings.Count(err.Error(), "["+m+"]"); n > 0 {
			parts = append(parts, fmt.Sprint(m, n))
		}
	}
	return strings.Join(parts, " ")
}

func TestBodyReturnsTheErrorsWithACancel(t *testing.T) {
	check.Bubble(t, "lists each one once", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		_, err := tick.RunAll(ctx, 2, func(_ context.Context, g *tick.Group) (int, error) {
			_, err := g.Go("bad", check.Failure(check.ErrBoom)).Wait()
			cancel()
			return 0, errors.Join(err, ctx.Err())
		})
		check.Is(t, err, context.Canceled)
		if n := strings.Count(err.Error(), "boom"); n != 1 {
			t.Fatalf("listed %d times: %q", n, err)
		}
	})
}

// A panic cancels RunAll at once, also if it comes in an error of the body that
// holds an earlier failure.
func TestPanicInTheErrorOfTheBodyCancels(t *testing.T) {
	check.Bubble(t, "at once", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		start := time.Now()
		_, err := tick.RunAll(ctx, 2, func(_ context.Context, g *tick.Group) (int, error) {
			_, failure := g.Go("bad", check.Failure(check.ErrBoom)).Wait()
			g.Go("wait", check.UntilCanceled)
			synctest.Wait()
			_, nested := tick.Run(ctx, 1, func(context.Context, *tick.Group) (int, error) { panic("p") })
			return 0, errors.Join(failure, nested)
		})
		check.Elapsed(t, start, 0)
		check.Is(t, err, check.ErrBoom)
		check.PanicError(t, err, "Run", "p")
		check.NotIs(t, err, context.DeadlineExceeded)
	})
}

func TestBodyWrapsARefusal(t *testing.T) {
	check.Bubble(t, "Run keeps what the body added", func(t *testing.T) {
		refused := fmt.Errorf("pool is full: %w", tick.ErrNotStarted)
		_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (int, error) {
			_, err := g.Go("bad", check.Failure(refused)).Wait()
			return 0, fmt.Errorf("load user: %w", err)
		})
		check.Is(t, err, refused)
		if !strings.HasPrefix(err.Error(), "load user: ") {
			t.Fatalf("got %q", err)
		}
	})
}

// A Map starts its workers one after the other. If a late one finds no item and an
// ended context, no work was cut.
func TestMapFinishedInSpiteOfACancel(t *testing.T) {
	// With one processor, the second worker cannot run before the first one is done.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	ctx, cancel := context.WithCancel(t.Context())
	calls := 0
	got, err := tick.Map(ctx, 2, "m", []int{1, 2}, func(_ context.Context, n int) (int, error) {
		if calls++; calls == 2 {
			cancel()
		}
		return n, nil
	})
	if calls != 2 {
		t.Skipf("the first worker made %d calls", calls)
	}
	check.Nil(t, err)
	if len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("got %v", got)
	}
}

// With millions of cleanups, a deeper stack for each one would end the process.
func TestCleanupsDoNotNest(t *testing.T) {
	var depths []int
	depth := func(context.Context) error {
		depths = append(depths, runtime.Callers(0, make([]uintptr, 1000)))
		return nil
	}
	_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (int, error) {
		for range 100 {
			g.Cleanup("c", depth)
		}
		return 0, nil
	})
	check.Nil(t, err)
	if len(depths) != 100 || depths[0] != depths[99] {
		t.Fatalf("%d cleanups, the first with %d frames and the last with %d", len(depths), depths[0], depths[len(depths)-1])
	}
}

func TestOldFailureAfterACancel(t *testing.T) {
	check.Bubble(t, "does not say that the cancel cut work", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		_, err := tick.RunAll(ctx, 1, func(_ context.Context, g *tick.Group) (int, error) {
			_, err := g.Go("bad", check.Failure(check.ErrBoom)).Wait()
			cancel() // all the work is done
			return 0, err
		})
		if err != check.ErrBoom {
			t.Fatalf("got %q", err)
		}
	})
}

func TestPanicInTwoErrors(t *testing.T) {
	check.Bubble(t, "is listed once, also if the body returns one of them", func(t *testing.T) {
		_, err := tick.RunAll(t.Context(), 2, func(_ context.Context, g *tick.Group) (int, error) {
			first := g.Go("first", func(context.Context) (int, error) { time.Sleep(time.Second); panic("first") })
			return g.Go("both", func(ctx context.Context) (int, error) {
				_, err := first.Wait()
				_, nested := tick.Run(context.WithoutCancel(ctx), 1, func(context.Context, *tick.Group) (int, error) { panic("second") })
				return 0, errors.Join(err, nested)
			}).Wait()
		})
		for _, p := range []string{"panicked: first", "panicked: second"} {
			if n := strings.Count(err.Error(), p); n != 1 {
				t.Errorf("%q is %d times in %q", p, n, err)
			}
		}
	})
}

func TestPanicAsReasonOfARefusal(t *testing.T) {
	check.Bubble(t, "is listed once", func(t *testing.T) {
		_, err := tick.RunAll(t.Context(), 1, func(_ context.Context, g *tick.Group) (int, error) {
			_, failure := g.Go("bad", check.Failure(check.ErrBoom)).Wait()
			_, _ = g.Go("panics", check.Panicking("p")).Wait()
			_, refusal := g.Go("late", check.Value(1)).Wait()
			check.Is(t, refusal, tick.ErrNotStarted)
			return 0, errors.Join(failure, refusal)
		})
		for _, text := range []string{"boom", "panicked: p"} {
			if n := strings.Count(err.Error(), text); n != 1 {
				t.Errorf("%q is %d times in %q", text, n, err)
			}
		}
	})
}

// A nested RunAll that is canceled returns its failures together with the cancel.
func TestRunAllKeepsAFailureThatIsJoinedWithACancel(t *testing.T) {
	nested := func(ctx context.Context) (int, error) {
		return tick.RunAll(ctx, 3, func(_ context.Context, g *tick.Group) (int, error) {
			g.Go("a", check.Failure(errors.New("[a]")))
			g.Go("b", check.Failure(errors.New("[b]")))
			return g.Go("wait", check.UntilCanceled).Wait()
		})
	}
	wrapped := func(ctx context.Context) (int, error) {
		_, err := nested(ctx)
		return 0, fmt.Errorf("[c]: %w", err)
	}
	count := func(t *testing.T, err error, text string, want int) {
		t.Helper()
		if n := strings.Count(err.Error(), text); n != want {
			t.Errorf("%q is %d times in %q, want %d", text, n, err, want)
		}
	}
	// classified is one error with two parts. One of them is a failure.
	classified := func(ctx context.Context) (int, error) {
		<-ctx.Done()
		return 0, fmt.Errorf("%w: %w", errors.New("[fetch]"), ctx.Err())
	}
	for _, tc := range []struct {
		name           string
		f              func(context.Context) (int, error)
		a, b, c, fetch int // how often each mark is in the error
	}{
		{"nested", nested, 1, 1, 0, 0},
		{"nested and wrapped", wrapped, 1, 1, 1, 0},
		{"a failure in one error with the cancel", classified, 0, 0, 0, 1},
	} {
		for _, cause := range []string{"the parent", "a panic"} {
			for _, returned := range []bool{false, true} {
				check.Bubble(t, fmt.Sprintf("%s, canceled by %s, returned by the body: %v", tc.name, cause, returned), func(t *testing.T) {
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					_, err := tick.RunAll(ctx, 2, func(_ context.Context, g *tick.Group) (int, error) {
						task := g.Go("nested", tc.f)
						synctest.Wait()
						if cause == "the parent" {
							cancel()
						} else {
							g.Go("panics", check.Panicking("p"))
						}
						if _, err := task.Wait(); returned {
							return 0, err
						}
						return 0, nil
					})
					if cause == "the parent" {
						check.Is(t, err, context.Canceled)
					} else {
						check.PanicError(t, err, "panics", "p")
					}
					count(t, err, "[a]", tc.a)
					count(t, err, "[b]", tc.b)
					if !returned { // the body may add to the cancel
						count(t, err, "[c]", tc.c)
						count(t, err, "[fetch]", tc.fetch)
					}
				})
			}
		}
	}
}

// After a panic, the body returns an old failure, a refusal and a new panic.
func TestNewPanicBesideARefusal(t *testing.T) {
	check.Bubble(t, "is in the error", func(t *testing.T) {
		_, err := tick.RunAll(t.Context(), 1, func(_ context.Context, g *tick.Group) (int, error) {
			_, failure := g.Go("bad", check.Failure(check.ErrBoom)).Wait()
			_, _ = g.Go("panics", check.Panicking("p")).Wait()
			_, refusal := g.Go("late", check.Value(1)).Wait()
			_, nested := tick.Run(context.Background(), 1, func(context.Context, *tick.Group) (int, error) { panic("new") })
			return 0, fmt.Errorf("body: %w", errors.Join(failure, refusal, nested))
		})
		if !strings.Contains(err.Error(), "panicked: new") {
			t.Errorf("got %q", err)
		}
	})
}

// The body often joins the errors of all its tasks. That must not take minutes.
func TestBodyJoinsManyFailures(t *testing.T) {
	const n = 100_000
	for name, order := range map[string]func([]error){"in order": func([]error) {}, "backwards": slices.Reverse[[]error]} {
		t.Run(name, func(t *testing.T) {
			start := time.Now()
			_, err := tick.RunAll(t.Context(), 4, func(_ context.Context, g *tick.Group) (int, error) {
				tasks := make([]*tick.Task[int], n)
				for i := range tasks {
					tasks[i] = g.Go("t", check.Failure(fmt.Errorf("[%d]", i)))
				}
				errs := make([]error, n)
				for i, task := range tasks {
					_, errs[i] = task.Wait()
				}
				order(errs)
				return 0, errors.Join(errs[:n/2]...)
			})
			if got := strings.Count(err.Error(), "["); got != n {
				t.Errorf("%d errors, want %d", got, n)
			}
			if d := time.Since(start); d > 10*time.Second {
				t.Errorf("took %v", d)
			}
		})
	}
}
