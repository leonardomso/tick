package group_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

func TestRun(t *testing.T) {
	errFirst := errors.New("first")

	check.Bubble(t, "each task has its own type", func(t *testing.T) {
		got, err := tick.Run(t.Context(), 2, func(_ context.Context, g *tick.Group) (string, error) {
			n := g.Go("n", check.Value(7))
			s := g.Go("s", check.Value("x"))
			nv, err := n.Wait()
			if err != nil {
				return "", err
			}
			sv, err := s.Wait()
			return fmt.Sprint(sv, nv), err
		})
		check.Nil(t, err)
		if got != "x7" {
			t.Fatalf("got %q", got)
		}
	})

	check.Bubble(t, "the body sees the first failure", func(t *testing.T) {
		start := time.Now()
		_, err := tick.Run(t.Context(), 2, func(ctx context.Context, g *tick.Group) (check.None, error) {
			g.Go("fails", check.Failure(errFirst))
			<-ctx.Done()
			check.Is(t, context.Cause(ctx), errFirst)
			return check.None{}, ctx.Err()
		})
		check.Is(t, err, errFirst)
		check.Elapsed(t, start, 0)
	})

	check.Bubble(t, "RunAll tells the body about a panic only", func(t *testing.T) {
		_, err := tick.RunAll(t.Context(), 2, func(ctx context.Context, g *tick.Group) (check.None, error) {
			_, _ = g.Go("fails", check.Failure(errFirst)).Wait()
			check.Nil(t, ctx.Err())
			g.Go("panics", func(context.Context) (check.None, error) { panic("bug") })
			<-ctx.Done()
			return check.None{}, nil
		})
		check.Is(t, err, errFirst)
		check.PanicError(t, err, "panics", "bug")
	})

	check.Bubble(t, "waits for every task", func(t *testing.T) {
		start := time.Now()
		_, err := tick.Run(t.Context(), 2, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("slow", check.After(time.Second))
			return check.None{}, nil
		})
		check.Nil(t, err)
		check.Elapsed(t, start, time.Second)
	})

	check.Bubble(t, "never exceeds the limit", func(t *testing.T) {
		var running, highest atomic.Int64
		start := time.Now()
		_, err := tick.Run(t.Context(), 3, func(_ context.Context, g *tick.Group) (check.None, error) {
			for range 9 {
				g.Go("count", func(context.Context) (check.None, error) {
					n := running.Add(1)
					defer running.Add(-1)
					for h := highest.Load(); n > h && !highest.CompareAndSwap(h, n); h = highest.Load() {
					}
					time.Sleep(time.Second)
					return check.None{}, nil
				})
			}
			return check.None{}, nil
		})
		check.Nil(t, err)
		if highest.Load() != 3 {
			t.Fatalf("ran %d tasks at once, want 3", highest.Load())
		}
		check.Elapsed(t, start, 3*time.Second)
	})

	check.Bubble(t, "a task can start a task after the body returned", func(t *testing.T) {
		var ran atomic.Bool
		_, err := tick.Run(t.Context(), 2, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("outer", func(context.Context) (check.None, error) {
				time.Sleep(time.Second)
				g.Go("inner", func(context.Context) (check.None, error) { ran.Store(true); return check.None{}, nil })
				return check.None{}, nil
			})
			return check.None{}, nil
		})
		check.Nil(t, err)
		if !ran.Load() {
			t.Fatal("inner task did not run")
		}
	})

	check.Bubble(t, "the context ends when Run returns", func(t *testing.T) {
		var ctx context.Context
		_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			return g.Go("keep", func(c context.Context) (check.None, error) { ctx = c; return check.None{}, nil }).Wait()
		})
		check.Nil(t, err)
		check.Is(t, ctx.Err(), context.Canceled)
	})
}

func TestRunFailure(t *testing.T) {
	check.Bubble(t, "cancels the siblings with the failure as cause", func(t *testing.T) {
		var cause error
		_, err := tick.Run(t.Context(), 2, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("sibling", func(ctx context.Context) (check.None, error) {
				<-ctx.Done()
				cause = context.Cause(ctx)
				return check.None{}, ctx.Err()
			})
			synctest.Wait()
			g.Go("bad", check.Failure(check.ErrBoom))
			return check.None{}, nil
		})
		if err != check.ErrBoom || cause != check.ErrBoom {
			t.Fatalf("got error %v with cause %v", err, cause)
		}
	})

	check.Bubble(t, "fails the group even if the caller handled it", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			_, _ = g.Go("bad", check.Failure(check.ErrBoom)).Wait()
			return check.None{}, nil
		})
		check.Is(t, err, check.ErrBoom)
	})

	check.Bubble(t, "returns only the first", func(t *testing.T) {
		second := errors.New("second")
		_, err := tick.Run(t.Context(), 2, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("late", func(ctx context.Context) (check.None, error) { <-ctx.Done(); return check.None{}, second })
			synctest.Wait()
			g.Go("first", check.Failure(check.ErrBoom))
			return check.None{}, nil
		})
		if err != check.ErrBoom {
			t.Fatalf("got %v", err)
		}
	})

	check.Bubble(t, "of the body cancels the tasks", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("wait", check.UntilCanceled)
			synctest.Wait()
			return check.None{}, check.ErrBoom
		})
		if err != check.ErrBoom {
			t.Fatalf("got %v", err)
		}
	})

	check.Bubble(t, "keeps the context that the body added", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			_, err := g.Go("bad", check.Failure(check.ErrBoom)).Wait()
			return check.None{}, fmt.Errorf("load user: %w", err)
		})
		if err == nil || err.Error() != "load user: boom" {
			t.Fatalf("got %v", err)
		}
	})

	check.Bubble(t, "is returned rather than a task that did not start", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			_, _ = g.Go("bad", check.Failure(check.ErrBoom)).Wait()
			_, err := g.Go("late", check.Value(1)).Wait()
			check.Is(t, err, tick.ErrNotStarted)
			check.Is(t, err, context.Canceled)
			check.Is(t, err, check.ErrBoom)
			return check.None{}, err
		})
		if err != check.ErrBoom {
			t.Fatalf("got %v", err)
		}
	})
}

func TestRunPanic(t *testing.T) {
	check.Bubble(t, "cancels the siblings at once", func(t *testing.T) {
		start := time.Now()
		_, err := tick.Run(t.Context(), 2, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("sibling", check.UntilCanceled)
			synctest.Wait()
			g.Go("bad", check.Panicking("boom"))
			return check.None{}, nil
		})
		if stack := check.PanicError(t, err, "bad", "boom"); !strings.Contains(stack, "Panicking") {
			t.Fatalf("the stack does not show the panic:\n%s", stack)
		}
		check.Elapsed(t, start, 0)
	})

	check.Bubble(t, "after another failure is not dropped", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 2, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("late", func(ctx context.Context) (check.None, error) { <-ctx.Done(); panic("late") })
			synctest.Wait()
			g.Go("first", check.Failure(check.ErrBoom))
			return check.None{}, nil
		})
		check.Is(t, err, check.ErrBoom)
		check.PanicError(t, err, "late", "late")
	})

	check.Bubble(t, "is returned once, even through a second task", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 2, func(_ context.Context, g *tick.Group) (check.None, error) {
			release := make(chan check.None)
			bad := g.Go("bad", func(context.Context) (int, error) { <-release; panic("p") })
			g.Go("reader", func(context.Context) (int, error) { return bad.Wait() })
			synctest.Wait()
			close(release)
			return check.None{}, nil
		})
		if strings.Count(err.Error(), "panicked") != 1 {
			t.Fatalf("got %q", err)
		}
	})

	check.Bubble(t, "in a nested group is not dropped", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 2, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("outer", func(ctx context.Context) (check.None, error) {
				return tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (check.None, error) {
					g.Go("inner", func(ctx context.Context) (check.None, error) { <-ctx.Done(); panic("late") })
					return check.None{}, nil
				})
			})
			synctest.Wait()
			return check.None{}, check.ErrBoom
		})
		check.Is(t, err, check.ErrBoom)
		check.PanicError(t, err, "inner", "late")
	})

	check.Bubble(t, "is told apart from a cancel", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("bad", check.Panicking(context.Canceled))
			return check.None{}, nil
		})
		check.PanicError(t, err, "bad", context.Canceled)
		check.NotIs(t, err, context.Canceled)
	})

	check.Bubble(t, "in the body waits for the tasks", func(t *testing.T) {
		ended := false
		got, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (int, error) {
			g.Go("wait", func(ctx context.Context) (check.None, error) {
				<-ctx.Done()
				time.Sleep(time.Second)
				ended = true
				return check.None{}, nil
			})
			synctest.Wait()
			panic("body")
		})
		check.PanicError(t, err, "Run", "body")
		if !ended || got != 0 {
			t.Fatalf("ended %v, got %d", ended, got)
		}
	})
}

func TestRunCancel(t *testing.T) {
	cause := errors.New("shutting down")

	check.Bubble(t, "Go returns at once when the group is full", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		ran := false
		_, err := tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("hold", func(ctx context.Context) (check.None, error) {
				<-ctx.Done()
				time.Sleep(time.Minute)
				return check.None{}, nil
			})
			time.AfterFunc(time.Second, func() { cancel(cause) })
			start := time.Now()
			_, err := g.Go("late", func(context.Context) (check.None, error) { ran = true; return check.None{}, nil }).Wait()
			check.Elapsed(t, start, time.Second)
			check.Is(t, err, tick.ErrNotStarted)
			return check.None{}, nil
		})
		check.Is(t, err, context.Canceled)
		check.Is(t, err, cause)
		if ran {
			t.Fatal("the task ran after the cancel")
		}
	})

	check.Bubble(t, "a task never starts after it", func(t *testing.T) {
		// The worker and the cancel become ready together.
		for range 200 {
			_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (check.None, error) {
				g.Go("bad", check.Failure(check.ErrBoom))
				g.Go("late", func(_ context.Context) (check.None, error) { t.Error("ran"); return check.None{}, nil })
				return check.None{}, nil
			})
			check.Is(t, err, check.ErrBoom)
		}
	})

	t.Run("stops a task that has a worker but did not start", func(t *testing.T) {
		// With one processor, the worker cannot run before the body waits.
		defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
		ctx, cancel := context.WithCancel(t.Context())
		_, err := tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			task := g.Go("late", func(context.Context) (check.None, error) { t.Error("ran"); return check.None{}, nil })
			cancel()
			return task.Wait()
		})
		check.Is(t, err, tick.ErrNotStarted)
		check.Is(t, err, context.Canceled)
	})

	check.Bubble(t, "is not a failure if all the work is done", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		got, err := tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (int, error) {
			v, err := g.Go("done", check.Value(3)).Wait()
			cancel()
			return v, err
		})
		check.Nil(t, err)
		if got != 3 {
			t.Fatalf("got %d", got)
		}
	})

	check.Bubble(t, "is returned with a failure that follows it", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		_, err := tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("bad", func(ctx context.Context) (check.None, error) { <-ctx.Done(); return check.None{}, check.ErrBoom })
			synctest.Wait()
			cancel(cause)
			return check.None{}, nil
		})
		check.Is(t, err, context.Canceled)
		check.Is(t, err, cause)
		check.Is(t, err, check.ErrBoom)
	})

	check.Bubble(t, "keeps the context that the body added", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		_, err := tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			cancel(cause)
			_, err := g.Go("late", check.Value(1)).Wait()
			return check.None{}, fmt.Errorf("load plan: %w", err)
		})
		check.Is(t, err, context.Canceled)
		check.Is(t, err, cause)
		if !strings.HasPrefix(err.Error(), "load plan: ") || strings.Count(err.Error(), cause.Error()) != 1 {
			t.Fatalf("got %q", err)
		}
	})

	check.Bubble(t, "matches the error and the cause, whichever the body returns", func(t *testing.T) {
		for _, read := range []func(context.Context) error{context.Context.Err, context.Cause} {
			ctx, cancel := context.WithCancelCause(t.Context())
			_, err := tick.Run(ctx, 1, func(context.Context, *tick.Group) (check.None, error) {
				cancel(cause)
				return check.None{}, read(ctx)
			})
			check.Is(t, err, context.Canceled)
			check.Is(t, err, cause)
		}
	})

	check.Bubble(t, "by a deadline matches DeadlineExceeded", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (int, error) { return g.Go("wait", check.UntilCanceled).Wait() })
		check.Is(t, err, context.DeadlineExceeded)
		check.NotIs(t, err, context.Canceled)
	})
}

func TestRunAll(t *testing.T) {
	errs := []error{errors.New("a"), errors.New("b"), errors.New("c")}

	check.Bubble(t, "lets every task finish and returns each error once", func(t *testing.T) {
		finished := false
		_, err := tick.RunAll(t.Context(), 4, func(_ context.Context, g *tick.Group) (check.None, error) {
			var tasks []*tick.Task[int]
			for _, e := range errs {
				tasks = append(tasks, g.Go("bad", check.Failure(e)))
			}
			g.Go("slow", func(ctx context.Context) (check.None, error) {
				time.Sleep(time.Second)
				finished = ctx.Err() == nil
				return check.None{}, nil
			})
			_, err := tasks[0].Wait()
			return check.None{}, err
		})
		for _, e := range errs {
			if strings.Count(err.Error(), e.Error()) != 1 {
				t.Fatalf("want %v once in %q", e, err)
			}
		}
		if !finished {
			t.Fatal("the slow task was canceled")
		}
	})

	check.Bubble(t, "a panic still cancels, joined with the errors", func(t *testing.T) {
		start := time.Now()
		_, err := tick.RunAll(t.Context(), 3, func(_ context.Context, g *tick.Group) (check.None, error) {
			_, _ = g.Go("bad", check.Failure(check.ErrBoom)).Wait()
			g.Go("wait", check.UntilCanceled)
			g.Go("panic", check.Panicking("p"))
			return check.None{}, nil
		})
		check.Is(t, err, check.ErrBoom)
		check.PanicError(t, err, "panic", "p")
		check.NotIs(t, err, context.Canceled)
		check.Elapsed(t, start, 0)
	})

	check.Bubble(t, "reports a cancel once", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		_, err := tick.RunAll(ctx, 3, func(_ context.Context, g *tick.Group) (check.None, error) {
			_, _ = g.Go("bad", check.Failure(check.ErrBoom)).Wait()
			g.Go("a", check.UntilCanceled)
			g.Go("b", check.UntilCanceled)
			cancel()
			return check.None{}, ctx.Err()
		})
		check.Is(t, err, check.ErrBoom)
		if strings.Count(err.Error(), context.Canceled.Error()) != 1 {
			t.Fatalf("got %q", err)
		}
	})
}

func TestGoexit(t *testing.T) {
	exit := func(context.Context) (int, error) { runtime.Goexit(); return 0, nil }

	check.Bubble(t, "in a task is a failure, and the worker is replaced", func(t *testing.T) {
		_, err := tick.RunAll(t.Context(), 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			_, err := g.Go("exit", exit).Wait()
			check.Is(t, err, tick.ErrGoexit)
			v, err := g.Go("next", check.Value(1)).Wait()
			check.Nil(t, err)
			if v != 1 {
				t.Errorf("got %d", v)
			}
			return check.None{}, nil
		})
		check.Is(t, err, tick.ErrGoexit)
	})

	check.Bubble(t, "in the body still waits and cleans up", func(t *testing.T) {
		var order []string
		done := make(chan check.None)
		go func() {
			defer close(done)
			_, _ = tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (check.None, error) {
				g.Cleanup("c", func(context.Context) error { order = append(order, "cleanup"); return nil })
				g.Go("wait", func(ctx context.Context) (check.None, error) {
					<-ctx.Done()
					order = append(order, "task")
					return check.None{}, nil
				})
				synctest.Wait()
				runtime.Goexit()
				return check.None{}, nil
			})
			t.Error("Run returned")
		}()
		<-done
		if !slices.Equal(order, []string{"task", "cleanup"}) {
			t.Fatalf("got %v", order)
		}
	})
}

func TestCleanup(t *testing.T) {
	check.Bubble(t, "runs after the tasks, in reverse order, even after a failure", func(t *testing.T) {
		type key struct{}
		var order []string
		record := func(s string) func(context.Context) error {
			return func(ctx context.Context) error {
				if ctx.Err() != nil || ctx.Value(key{}) != "v" {
					t.Errorf("cleanup context: %v, value %v", ctx.Err(), ctx.Value(key{}))
				}
				order = append(order, s)
				return nil
			}
		}
		_, err := tick.Run(context.WithValue(t.Context(), key{}, "v"), 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Cleanup("1", record("1"))
			g.Cleanup("2", record("2"))
			g.Go("bad", func(context.Context) (check.None, error) {
				time.Sleep(time.Second)
				order = append(order, "task")
				return check.None{}, check.ErrBoom
			})
			return check.None{}, nil
		})
		check.Is(t, err, check.ErrBoom)
		if !slices.Equal(order, []string{"task", "2", "1"}) {
			t.Fatalf("got %v", order)
		}
	})

	check.Bubble(t, "errors and panics are returned and stop nothing", func(t *testing.T) {
		ran := false
		_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Cleanup("last", func(context.Context) error { ran = true; return nil })
			g.Cleanup("panics", func(context.Context) error { panic("p") })
			g.Cleanup("fails", func(context.Context) error { return check.ErrBoom })
			return check.None{}, nil
		})
		check.Is(t, err, check.ErrBoom)
		check.PanicError(t, err, "panics", "p")
		if !ran {
			t.Fatal("a cleanup was skipped")
		}
	})
}

func TestNestedWork(t *testing.T) {
	check.Bubble(t, "in its own group does not deadlock", func(t *testing.T) {
		got, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (int, error) {
			return g.Go("outer", func(ctx context.Context) (int, error) {
				return tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (int, error) { return g.Go("inner", check.Value(5)).Wait() })
			}).Wait()
		})
		check.Nil(t, err)
		if got != 5 {
			t.Fatalf("got %d", got)
		}
	})

	check.Bubble(t, "in the same full group is freed by a cancel", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (int, error) {
			return g.Go("outer", func(context.Context) (int, error) { return g.Go("inner", check.Value(5)).Wait() }).Wait()
		})
		check.Is(t, err, context.DeadlineExceeded)
	})
}

func TestGroupMisuse(t *testing.T) {
	body := func(context.Context, *tick.Group) (check.None, error) { return check.None{}, nil }
	for _, limit := range []tick.Limit{0, -1} {
		check.Panics(t, func() { _, _ = tick.Run(t.Context(), limit, body) })
		check.Panics(t, func() { _, _ = tick.RunAll(t.Context(), limit, body) })
		check.Panics(t, func() {
			_, _ = tick.Map(t.Context(), limit, "m", []int{}, func(context.Context, int) (int, error) { return 0, nil })
		})
	}
	var g *tick.Group
	_, err := tick.Run(t.Context(), 1, func(_ context.Context, inner *tick.Group) (check.None, error) { g = inner; return check.None{}, nil })
	check.Nil(t, err)
	check.Panics(t, func() { g.Go("late", check.Value(1)) })
	check.Panics(t, func() { g.Cleanup("late", func(context.Context) error { return nil }) })
}

func TestTaskWaitContext(t *testing.T) {
	check.Bubble(t, "stops waiting and leaves the task alone", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			task := g.Go("slow", check.After(time.Minute))
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			_, err := task.WaitContext(ctx)
			check.Is(t, err, context.DeadlineExceeded)
			for range 2 {
				v, err := task.WaitContext(t.Context())
				check.Nil(t, err)
				if v != 1 {
					t.Errorf("got %d", v)
				}
			}
			return check.None{}, nil
		})
		check.Nil(t, err)
	})
}

// TestGroupLateTasks starts tasks from tasks while the workers are ending. A
// call of Go that misses a free slot would block for good.
func TestGroupLateTasks(t *testing.T) {
	check.Bubble(t, "all run", func(t *testing.T) {
		for range 3000 {
			var ran atomic.Int64
			_, err := tick.Run(t.Context(), 3, func(_ context.Context, g *tick.Group) (check.None, error) {
				for range 2 {
					g.Go("outer", func(context.Context) (check.None, error) {
						for range 4 {
							g.Go("inner", func(context.Context) (check.None, error) { ran.Add(1); return check.None{}, nil })
						}
						return check.None{}, nil
					})
				}
				return check.None{}, nil
			})
			check.Nil(t, err)
			if ran.Load() != 8 {
				t.Fatalf("ran %d", ran.Load())
			}
		}
	})
}

// TestGroupStress looks for races, with the race detector, where starts,
// failures and cancels meet.
func TestGroupStress(t *testing.T) {
	check.Bubble(t, "mixed", func(t *testing.T) {
		for i := range 500 {
			ctx, cancel := context.WithCancel(t.Context())
			var started, ended atomic.Int64
			_, _ = tick.Run(ctx, tick.Limit(1+i%7), func(_ context.Context, g *tick.Group) (check.None, error) {
				for n := range 20 {
					g.Go("task", func(context.Context) (check.None, error) {
						started.Add(1)
						defer ended.Add(1)
						switch {
						case n == 17 && i%5 == 0:
							panic(n)
						case n == 13 && i%3 == 0:
							return check.None{}, check.ErrBoom
						case n == 11 && i%4 == 0:
							cancel()
						case n == 5 && i%6 == 0:
							runtime.Goexit()
						}
						runtime.Gosched()
						return check.None{}, nil
					})
				}
				return check.None{}, nil
			})
			cancel()
			if started.Load() != ended.Load() {
				t.Fatalf("Run returned with %d of %d tasks ended", ended.Load(), started.Load())
			}
		}
	})
}

func TestWaitContextCause(t *testing.T) {
	check.Bubble(t, "matches the cause of its context", func(t *testing.T) {
		cause := errors.New("because")
		_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			task := g.Go("slow", check.After(time.Minute))
			ctx, cancel := context.WithCancelCause(t.Context())
			cancel(cause)
			_, err := task.WaitContext(ctx)
			check.Is(t, err, context.Canceled)
			check.Is(t, err, cause)
			return check.None{}, nil
		})
		check.Nil(t, err)
	})
}

func TestRunAllListsAPanicOnce(t *testing.T) {
	check.Bubble(t, "also when another task returns it", func(t *testing.T) {
		_, err := tick.RunAll(t.Context(), 3, func(_ context.Context, g *tick.Group) (check.None, error) {
			up := make(chan struct{})
			g.Go("a", func(context.Context) (int, error) { <-up; panic("a") })
			b := g.Go("b", func(ctx context.Context) (int, error) { close(up); <-ctx.Done(); panic("b") })
			g.Go("c", func(context.Context) (int, error) { _, err := b.Wait(); return 0, err })
			return check.None{}, nil
		})
		if n := strings.Count(err.Error(), `task "b" panicked`); n != 1 {
			t.Fatalf("panic of b listed %d times: %v", n, err)
		}
	})
}

func TestNestedGoexitAfterASiblingPanicked(t *testing.T) {
	check.Bubble(t, "is a Goexit, not a second panic", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 2, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("sibling", func(context.Context) (int, error) { time.Sleep(time.Second); panic("p") })
			inner := g.Go("inner", func(ctx context.Context) (int, error) {
				return tick.Run(ctx, 1, func(context.Context, *tick.Group) (int, error) { <-ctx.Done(); runtime.Goexit(); return 0, nil })
			})
			_, err := inner.Wait()
			check.Is(t, err, tick.ErrGoexit)
			return check.None{}, nil
		})
		check.PanicError(t, err, "sibling", "p")
	})
}

func TestNewPanicBesideItsCause(t *testing.T) {
	check.Bubble(t, "is not lost", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 2, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("outer", func(ctx context.Context) (check.None, error) {
				return tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (check.None, error) {
					g.Cleanup("close", func(context.Context) error { panic("second") })
					return g.Go("wait", func(ctx context.Context) (check.None, error) {
						<-ctx.Done()
						return check.None{}, context.Cause(ctx)
					}).Wait()
				})
			})
			synctest.Wait()
			g.Go("bad", check.Panicking("first"))
			return check.None{}, nil
		})
		for _, want := range []string{"first", "second"} {
			if !strings.Contains(err.Error(), "panicked: "+want) {
				t.Errorf("the panic %q is missing in %q", want, err)
			}
		}
	})
}

func TestCleanupGoexitEndsContext(t *testing.T) {
	check.Bubble(t, "ends", func(t *testing.T) {
		parent, cancel := context.WithCancel(t.Context())
		defer cancel()
		var ctx context.Context
		go func() {
			_, _ = tick.Run(parent, 1, func(_ context.Context, g *tick.Group) (check.None, error) {
				g.Cleanup("exit", func(context.Context) error { runtime.Goexit(); return nil })
				return g.Go("keep", func(c context.Context) (check.None, error) { ctx = c; return check.None{}, nil }).Wait()
			})
		}()
		synctest.Wait()
		check.Is(t, ctx.Err(), context.Canceled)
	})
}

// A panic must reach somebody even when Run cannot return it, because something
// called runtime.Goexit on its goroutine. It then crashes the process, so this
// test runs itself in a second one.
func TestPanicWithGoexitInRun(t *testing.T) {
	if runtime.GOARCH == "wasm" {
		t.Skip("cannot start a process")
	}
	for _, where := range []string{"body", "cleanup"} {
		t.Run(where, func(t *testing.T) {
			if os.Getenv("TICK_CRASH") == "1" {
				_, _ = tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (check.None, error) {
					_, _ = g.Go("hidden", check.Panicking("do not lose this")).Wait()
					if where == "body" {
						runtime.Goexit()
					}
					g.Cleanup("c", func(context.Context) error { runtime.Goexit(); return nil })
					return check.None{}, nil
				})
				return
			}
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPanicWithGoexitInRun$/^"+where+"$")
			cmd.Env = append(os.Environ(), "TICK_CRASH=1")
			out, err := cmd.CombinedOutput()
			if err == nil || !strings.Contains(string(out), "do not lose this") {
				t.Fatalf("the panic was lost: %v\n%s", err, out)
			}
		})
	}
}
