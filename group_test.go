package tick_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
)

type none = struct{}

func TestRun(t *testing.T) {
	bubble(t, "each task has its own type", func(t *testing.T) {
		got, err := tick.Run(t.Context(), 2, func(g *tick.Group) (string, error) {
			n := g.Go("n", value(7))
			s := g.Go("s", value("x"))
			nv, err := n.Wait()
			if err != nil {
				return "", err
			}
			sv, err := s.Wait()
			return fmt.Sprint(sv, nv), err
		})
		wantNil(t, err)
		if got != "x7" {
			t.Fatalf("got %q", got)
		}
	})

	bubble(t, "waits for every task", func(t *testing.T) {
		start := time.Now()
		_, err := tick.Run(t.Context(), 2, func(g *tick.Group) (none, error) {
			g.Go("slow", after(time.Second))
			return none{}, nil
		})
		wantNil(t, err)
		wantElapsed(t, start, time.Second)
	})

	bubble(t, "never exceeds the limit", func(t *testing.T) {
		var running, highest atomic.Int64
		start := time.Now()
		_, err := tick.Run(t.Context(), 3, func(g *tick.Group) (none, error) {
			for range 9 {
				g.Go("count", func(context.Context) (none, error) {
					n := running.Add(1)
					defer running.Add(-1)
					for h := highest.Load(); n > h && !highest.CompareAndSwap(h, n); h = highest.Load() {
					}
					time.Sleep(time.Second)
					return none{}, nil
				})
			}
			return none{}, nil
		})
		wantNil(t, err)
		if highest.Load() != 3 {
			t.Fatalf("ran %d tasks at once, want 3", highest.Load())
		}
		wantElapsed(t, start, 3*time.Second)
	})

	bubble(t, "a task can start a task after the body returned", func(t *testing.T) {
		var ran atomic.Bool
		_, err := tick.Run(t.Context(), 2, func(g *tick.Group) (none, error) {
			g.Go("outer", func(context.Context) (none, error) {
				time.Sleep(time.Second)
				g.Go("inner", func(context.Context) (none, error) { ran.Store(true); return none{}, nil })
				return none{}, nil
			})
			return none{}, nil
		})
		wantNil(t, err)
		if !ran.Load() {
			t.Fatal("inner task did not run")
		}
	})

	bubble(t, "the context ends when Run returns", func(t *testing.T) {
		var ctx context.Context
		_, err := tick.Run(t.Context(), 1, func(g *tick.Group) (none, error) {
			return g.Go("keep", func(c context.Context) (none, error) { ctx = c; return none{}, nil }).Wait()
		})
		wantNil(t, err)
		wantIs(t, ctx.Err(), context.Canceled)
	})
}

func TestRunFailure(t *testing.T) {
	bubble(t, "cancels the siblings with the failure as cause", func(t *testing.T) {
		var cause error
		_, err := tick.Run(t.Context(), 2, func(g *tick.Group) (none, error) {
			g.Go("sibling", func(ctx context.Context) (none, error) {
				<-ctx.Done()
				cause = context.Cause(ctx)
				return none{}, ctx.Err()
			})
			synctest.Wait()
			g.Go("bad", failure(errBoom))
			return none{}, nil
		})
		if err != errBoom || cause != errBoom {
			t.Fatalf("got error %v with cause %v", err, cause)
		}
	})

	bubble(t, "fails the group even if the caller handled it", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 1, func(g *tick.Group) (none, error) {
			_, _ = g.Go("bad", failure(errBoom)).Wait()
			return none{}, nil
		})
		wantIs(t, err, errBoom)
	})

	bubble(t, "returns only the first", func(t *testing.T) {
		second := errors.New("second")
		_, err := tick.Run(t.Context(), 2, func(g *tick.Group) (none, error) {
			g.Go("late", func(ctx context.Context) (none, error) { <-ctx.Done(); return none{}, second })
			synctest.Wait()
			g.Go("first", failure(errBoom))
			return none{}, nil
		})
		if err != errBoom {
			t.Fatalf("got %v", err)
		}
	})

	bubble(t, "of the body cancels the tasks", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 1, func(g *tick.Group) (none, error) {
			g.Go("wait", untilCanceled)
			synctest.Wait()
			return none{}, errBoom
		})
		if err != errBoom {
			t.Fatalf("got %v", err)
		}
	})

	bubble(t, "keeps the context that the body added", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 1, func(g *tick.Group) (none, error) {
			_, err := g.Go("bad", failure(errBoom)).Wait()
			return none{}, fmt.Errorf("load user: %w", err)
		})
		if err == nil || err.Error() != "load user: boom" {
			t.Fatalf("got %v", err)
		}
	})

	bubble(t, "is returned rather than a task that did not start", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 1, func(g *tick.Group) (none, error) {
			_, _ = g.Go("bad", failure(errBoom)).Wait()
			_, err := g.Go("late", value(1)).Wait()
			wantIs(t, err, tick.ErrNotStarted)
			wantIs(t, err, context.Canceled)
			wantIs(t, err, errBoom)
			return none{}, err
		})
		if err != errBoom {
			t.Fatalf("got %v", err)
		}
	})
}

func TestRunPanic(t *testing.T) {
	bubble(t, "cancels the siblings at once", func(t *testing.T) {
		start := time.Now()
		_, err := tick.Run(t.Context(), 2, func(g *tick.Group) (none, error) {
			g.Go("sibling", untilCanceled)
			synctest.Wait()
			g.Go("bad", panicking("boom"))
			return none{}, nil
		})
		if stack := wantPanicError(t, err, "bad", "boom"); !strings.Contains(stack, "panicking") {
			t.Fatalf("the stack does not show the panic:\n%s", stack)
		}
		wantElapsed(t, start, 0)
	})

	bubble(t, "after another failure is not dropped", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 2, func(g *tick.Group) (none, error) {
			g.Go("late", func(ctx context.Context) (none, error) { <-ctx.Done(); panic("late") })
			synctest.Wait()
			g.Go("first", failure(errBoom))
			return none{}, nil
		})
		wantIs(t, err, errBoom)
		wantPanicError(t, err, "late", "late")
	})

	bubble(t, "is returned once, even through a second task", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 2, func(g *tick.Group) (none, error) {
			release := make(chan none)
			bad := g.Go("bad", func(context.Context) (int, error) { <-release; panic("p") })
			g.Go("reader", func(context.Context) (int, error) { return bad.Wait() })
			synctest.Wait()
			close(release)
			return none{}, nil
		})
		if strings.Count(err.Error(), "panicked") != 1 {
			t.Fatalf("got %q", err)
		}
	})

	bubble(t, "in a nested group is not dropped", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 2, func(g *tick.Group) (none, error) {
			g.Go("outer", func(ctx context.Context) (none, error) {
				return tick.Run(ctx, 1, func(g *tick.Group) (none, error) {
					g.Go("inner", func(ctx context.Context) (none, error) { <-ctx.Done(); panic("late") })
					return none{}, nil
				})
			})
			synctest.Wait()
			return none{}, errBoom
		})
		wantIs(t, err, errBoom)
		wantPanicError(t, err, "inner", "late")
	})

	bubble(t, "is told apart from a cancel", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 1, func(g *tick.Group) (none, error) {
			g.Go("bad", panicking(context.Canceled))
			return none{}, nil
		})
		wantPanicError(t, err, "bad", context.Canceled)
		wantNotIs(t, err, context.Canceled)
	})

	bubble(t, "in the body waits for the tasks", func(t *testing.T) {
		ended := false
		got, err := tick.Run(t.Context(), 1, func(g *tick.Group) (int, error) {
			g.Go("wait", func(ctx context.Context) (none, error) {
				<-ctx.Done()
				time.Sleep(time.Second)
				ended = true
				return none{}, nil
			})
			synctest.Wait()
			panic("body")
		})
		wantPanicError(t, err, "Run", "body")
		if !ended || got != 0 {
			t.Fatalf("ended %v, got %d", ended, got)
		}
	})
}

func TestRunCancel(t *testing.T) {
	cause := errors.New("shutting down")

	bubble(t, "Go returns at once when the group is full", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		ran := false
		_, err := tick.Run(ctx, 1, func(g *tick.Group) (none, error) {
			g.Go("hold", func(ctx context.Context) (none, error) {
				<-ctx.Done()
				time.Sleep(time.Minute)
				return none{}, nil
			})
			time.AfterFunc(time.Second, func() { cancel(cause) })
			start := time.Now()
			_, err := g.Go("late", func(context.Context) (none, error) { ran = true; return none{}, nil }).Wait()
			wantElapsed(t, start, time.Second)
			wantIs(t, err, tick.ErrNotStarted)
			return none{}, nil
		})
		wantIs(t, err, context.Canceled)
		wantIs(t, err, cause)
		if ran {
			t.Fatal("the task ran after the cancel")
		}
	})

	bubble(t, "a task never starts after it", func(t *testing.T) {
		// The worker and the cancel become ready together.
		for range 200 {
			_, err := tick.Run(t.Context(), 1, func(g *tick.Group) (none, error) {
				g.Go("bad", failure(errBoom))
				g.Go("late", func(ctx context.Context) (none, error) { t.Error("ran"); return none{}, nil })
				return none{}, nil
			})
			wantIs(t, err, errBoom)
		}
	})

	t.Run("stops a task that has a worker but did not start", func(t *testing.T) {
		// With one processor, the worker cannot run before the body waits.
		defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
		ctx, cancel := context.WithCancel(t.Context())
		_, err := tick.Run(ctx, 1, func(g *tick.Group) (none, error) {
			task := g.Go("late", func(context.Context) (none, error) { t.Error("ran"); return none{}, nil })
			cancel()
			return task.Wait()
		})
		wantIs(t, err, tick.ErrNotStarted)
		wantIs(t, err, context.Canceled)
	})

	bubble(t, "is not a failure if all the work is done", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		got, err := tick.Run(ctx, 1, func(g *tick.Group) (int, error) {
			v, err := g.Go("done", value(3)).Wait()
			cancel()
			return v, err
		})
		wantNil(t, err)
		if got != 3 {
			t.Fatalf("got %d", got)
		}
	})

	bubble(t, "is returned with a failure that follows it", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		_, err := tick.Run(ctx, 1, func(g *tick.Group) (none, error) {
			g.Go("bad", func(ctx context.Context) (none, error) { <-ctx.Done(); return none{}, errBoom })
			synctest.Wait()
			cancel(cause)
			return none{}, nil
		})
		wantIs(t, err, context.Canceled)
		wantIs(t, err, cause)
		wantIs(t, err, errBoom)
	})

	bubble(t, "keeps the context that the body added", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		_, err := tick.Run(ctx, 1, func(g *tick.Group) (none, error) {
			cancel(cause)
			_, err := g.Go("late", value(1)).Wait()
			return none{}, fmt.Errorf("load plan: %w", err)
		})
		wantIs(t, err, context.Canceled)
		wantIs(t, err, cause)
		if !strings.HasPrefix(err.Error(), "load plan: ") || strings.Count(err.Error(), cause.Error()) != 1 {
			t.Fatalf("got %q", err)
		}
	})

	bubble(t, "matches the error and the cause, whichever the body returns", func(t *testing.T) {
		for _, read := range []func(context.Context) error{context.Context.Err, context.Cause} {
			ctx, cancel := context.WithCancelCause(t.Context())
			_, err := tick.Run(ctx, 1, func(*tick.Group) (none, error) {
				cancel(cause)
				return none{}, read(ctx)
			})
			wantIs(t, err, context.Canceled)
			wantIs(t, err, cause)
		}
	})

	bubble(t, "by a deadline matches DeadlineExceeded", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := tick.Run(ctx, 1, func(g *tick.Group) (int, error) { return g.Go("wait", untilCanceled).Wait() })
		wantIs(t, err, context.DeadlineExceeded)
		wantNotIs(t, err, context.Canceled)
	})
}

func TestRunAll(t *testing.T) {
	errs := []error{errors.New("a"), errors.New("b"), errors.New("c")}

	bubble(t, "lets every task finish and returns each error once", func(t *testing.T) {
		finished := false
		_, err := tick.RunAll(t.Context(), 4, func(g *tick.Group) (none, error) {
			var tasks []*tick.Task[int]
			for _, e := range errs {
				tasks = append(tasks, g.Go("bad", failure(e)))
			}
			g.Go("slow", func(ctx context.Context) (none, error) {
				time.Sleep(time.Second)
				finished = ctx.Err() == nil
				return none{}, nil
			})
			_, err := tasks[0].Wait()
			return none{}, err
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

	bubble(t, "a panic still cancels, joined with the errors", func(t *testing.T) {
		start := time.Now()
		_, err := tick.RunAll(t.Context(), 3, func(g *tick.Group) (none, error) {
			_, _ = g.Go("bad", failure(errBoom)).Wait()
			g.Go("wait", untilCanceled)
			g.Go("panic", panicking("p"))
			return none{}, nil
		})
		wantIs(t, err, errBoom)
		wantPanicError(t, err, "panic", "p")
		wantNotIs(t, err, context.Canceled)
		wantElapsed(t, start, 0)
	})

	bubble(t, "reports a cancel once", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		_, err := tick.RunAll(ctx, 3, func(g *tick.Group) (none, error) {
			_, _ = g.Go("bad", failure(errBoom)).Wait()
			g.Go("a", untilCanceled)
			g.Go("b", untilCanceled)
			cancel()
			return none{}, ctx.Err()
		})
		wantIs(t, err, errBoom)
		if strings.Count(err.Error(), context.Canceled.Error()) != 1 {
			t.Fatalf("got %q", err)
		}
	})
}

func TestGoexit(t *testing.T) {
	exit := func(context.Context) (int, error) { runtime.Goexit(); return 0, nil }

	bubble(t, "in a task is a failure, and the worker is replaced", func(t *testing.T) {
		_, err := tick.RunAll(t.Context(), 1, func(g *tick.Group) (none, error) {
			_, err := g.Go("exit", exit).Wait()
			wantIs(t, err, tick.ErrGoexit)
			v, err := g.Go("next", value(1)).Wait()
			wantNil(t, err)
			if v != 1 {
				t.Errorf("got %d", v)
			}
			return none{}, nil
		})
		wantIs(t, err, tick.ErrGoexit)
	})

	bubble(t, "in the body still waits and cleans up", func(t *testing.T) {
		var order []string
		done := make(chan none)
		go func() {
			defer close(done)
			_, _ = tick.Run(t.Context(), 1, func(g *tick.Group) (none, error) {
				g.Cleanup("c", func(context.Context) error { order = append(order, "cleanup"); return nil })
				g.Go("wait", func(ctx context.Context) (none, error) {
					<-ctx.Done()
					order = append(order, "task")
					return none{}, nil
				})
				synctest.Wait()
				runtime.Goexit()
				return none{}, nil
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
	bubble(t, "runs after the tasks, in reverse order, even after a failure", func(t *testing.T) {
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
		_, err := tick.Run(context.WithValue(t.Context(), key{}, "v"), 1, func(g *tick.Group) (none, error) {
			g.Cleanup("1", record("1"))
			g.Cleanup("2", record("2"))
			g.Go("bad", func(context.Context) (none, error) {
				time.Sleep(time.Second)
				order = append(order, "task")
				return none{}, errBoom
			})
			return none{}, nil
		})
		wantIs(t, err, errBoom)
		if !slices.Equal(order, []string{"task", "2", "1"}) {
			t.Fatalf("got %v", order)
		}
	})

	bubble(t, "errors and panics are returned and stop nothing", func(t *testing.T) {
		ran := false
		_, err := tick.Run(t.Context(), 1, func(g *tick.Group) (none, error) {
			g.Cleanup("last", func(context.Context) error { ran = true; return nil })
			g.Cleanup("panics", func(context.Context) error { panic("p") })
			g.Cleanup("fails", func(context.Context) error { return errBoom })
			return none{}, nil
		})
		wantIs(t, err, errBoom)
		wantPanicError(t, err, "panics", "p")
		if !ran {
			t.Fatal("a cleanup was skipped")
		}
	})
}

func TestNestedWork(t *testing.T) {
	bubble(t, "in its own group does not deadlock", func(t *testing.T) {
		got, err := tick.Run(t.Context(), 1, func(g *tick.Group) (int, error) {
			return g.Go("outer", func(ctx context.Context) (int, error) {
				return tick.Run(ctx, 1, func(g *tick.Group) (int, error) { return g.Go("inner", value(5)).Wait() })
			}).Wait()
		})
		wantNil(t, err)
		if got != 5 {
			t.Fatalf("got %d", got)
		}
	})

	bubble(t, "in the same full group is freed by a cancel", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := tick.Run(ctx, 1, func(g *tick.Group) (int, error) {
			return g.Go("outer", func(context.Context) (int, error) { return g.Go("inner", value(5)).Wait() }).Wait()
		})
		wantIs(t, err, context.DeadlineExceeded)
	})
}

func TestGroupMisuse(t *testing.T) {
	body := func(*tick.Group) (none, error) { return none{}, nil }
	for _, limit := range []tick.Limit{0, -1} {
		wantPanic(t, func() { _, _ = tick.Run(t.Context(), limit, body) })
		wantPanic(t, func() { _, _ = tick.RunAll(t.Context(), limit, body) })
		wantPanic(t, func() {
			_, _ = tick.Map(t.Context(), limit, "m", []int{}, func(context.Context, int) (int, error) { return 0, nil })
		})
	}
	var g *tick.Group
	_, err := tick.Run(t.Context(), 1, func(inner *tick.Group) (none, error) { g = inner; return none{}, nil })
	wantNil(t, err)
	wantPanic(t, func() { g.Go("late", value(1)) })
	wantPanic(t, func() { g.Cleanup("late", func(context.Context) error { return nil }) })
}

func TestTaskWaitContext(t *testing.T) {
	bubble(t, "stops waiting and leaves the task alone", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 1, func(g *tick.Group) (none, error) {
			task := g.Go("slow", after(time.Minute))
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			_, err := task.WaitContext(ctx)
			wantIs(t, err, context.DeadlineExceeded)
			for range 2 {
				v, err := task.WaitContext(t.Context())
				wantNil(t, err)
				if v != 1 {
					t.Errorf("got %d", v)
				}
			}
			return none{}, nil
		})
		wantNil(t, err)
	})
}

// TestGroupLateTasks starts tasks from tasks while the workers are ending. A
// call of Go that misses a free slot would block for good.
func TestGroupLateTasks(t *testing.T) {
	bubble(t, "all run", func(t *testing.T) {
		for range 3000 {
			var ran atomic.Int64
			_, err := tick.Run(t.Context(), 3, func(g *tick.Group) (none, error) {
				for range 2 {
					g.Go("outer", func(context.Context) (none, error) {
						for range 4 {
							g.Go("inner", func(context.Context) (none, error) { ran.Add(1); return none{}, nil })
						}
						return none{}, nil
					})
				}
				return none{}, nil
			})
			wantNil(t, err)
			if ran.Load() != 8 {
				t.Fatalf("ran %d", ran.Load())
			}
		}
	})
}

// TestGroupStress looks for races, with the race detector, where starts,
// failures and cancels meet.
func TestGroupStress(t *testing.T) {
	bubble(t, "mixed", func(t *testing.T) {
		for i := range 500 {
			ctx, cancel := context.WithCancel(t.Context())
			var started, ended atomic.Int64
			_, _ = tick.Run(ctx, tick.Limit(1+i%7), func(g *tick.Group) (none, error) {
				for n := range 20 {
					g.Go("task", func(context.Context) (none, error) {
						started.Add(1)
						defer ended.Add(1)
						switch {
						case n == 17 && i%5 == 0:
							panic(n)
						case n == 13 && i%3 == 0:
							return none{}, errBoom
						case n == 11 && i%4 == 0:
							cancel()
						case n == 5 && i%6 == 0:
							runtime.Goexit()
						}
						runtime.Gosched()
						return none{}, nil
					})
				}
				return none{}, nil
			})
			cancel()
			if started.Load() != ended.Load() {
				t.Fatalf("Run returned with %d of %d tasks ended", ended.Load(), started.Load())
			}
		}
	})
}

func TestWaitContextCause(t *testing.T) {
	bubble(t, "matches the cause of its context", func(t *testing.T) {
		cause := errors.New("because")
		_, err := tick.Run(t.Context(), 1, func(g *tick.Group) (none, error) {
			task := g.Go("slow", after(time.Minute))
			ctx, cancel := context.WithCancelCause(t.Context())
			cancel(cause)
			_, err := task.WaitContext(ctx)
			wantIs(t, err, context.Canceled)
			wantIs(t, err, cause)
			return none{}, nil
		})
		wantNil(t, err)
	})
}

func TestRunAllListsAPanicOnce(t *testing.T) {
	bubble(t, "also when another task returns it", func(t *testing.T) {
		_, err := tick.RunAll(t.Context(), 3, func(g *tick.Group) (none, error) {
			up := make(chan struct{})
			g.Go("a", func(context.Context) (int, error) { <-up; panic("a") })
			b := g.Go("b", func(ctx context.Context) (int, error) { close(up); <-ctx.Done(); panic("b") })
			g.Go("c", func(context.Context) (int, error) { _, err := b.Wait(); return 0, err })
			return none{}, nil
		})
		if n := strings.Count(err.Error(), `task "b" panicked`); n != 1 {
			t.Fatalf("panic of b listed %d times: %v", n, err)
		}
	})
}

func TestNestedGoexitAfterASiblingPanicked(t *testing.T) {
	bubble(t, "is a Goexit, not a second panic", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 2, func(g *tick.Group) (none, error) {
			g.Go("sibling", func(context.Context) (int, error) { time.Sleep(time.Second); panic("p") })
			inner := g.Go("inner", func(ctx context.Context) (int, error) {
				return tick.Run(ctx, 1, func(*tick.Group) (int, error) { <-ctx.Done(); runtime.Goexit(); return 0, nil })
			})
			_, err := inner.Wait()
			wantIs(t, err, tick.ErrGoexit)
			return none{}, nil
		})
		wantPanicError(t, err, "sibling", "p")
	})
}
