package group_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

type badEnd struct {
	f     func()
	check func(t *testing.T, err error)
}

// badEnds are the ways in which a function can end without a return.
func badEnds() map[string]badEnd {
	return map[string]badEnd{
		"panic": {func() { panic("bad end") }, func(t *testing.T, err error) {
			t.Helper()
			if p, ok := errors.AsType[*tick.PanicError](err); !ok || p.Value != "bad end" {
				t.Fatalf("got %v, want the panic", err)
			}
			if n := strings.Count(err.Error(), "bad end"); n != 1 {
				t.Fatalf("listed %d times in %q", n, err)
			}
		}},
		"panic with nil": {func() { panic(nil) }, func(t *testing.T, err error) { //nolint:govet // the point of the test
			t.Helper()
			if _, ok := errors.AsType[*tick.PanicError](err); !ok {
				t.Fatalf("got %v, want a panic", err)
			}
		}},
		"Goexit": {runtime.Goexit, func(t *testing.T, err error) { t.Helper(); check.Is(t, err, tick.ErrGoexit) }},
	}
}

// badHook ends the nth call of one of its functions in a bad way.
func badHook(where string, n int64, bad func()) *tick.Hook {
	var calls atomic.Int64
	count := func() {
		if calls.Add(1) == n {
			bad()
		}
	}
	h := &tick.Hook{}
	if where == "TaskStart" {
		h.TaskStart = func(ctx context.Context, _ tick.TaskInfo) context.Context { count(); return ctx }
	} else {
		h.TaskEnd = func(context.Context, tick.TaskInfo, error) { count() }
	}
	return h
}

func TestHookEndsBadlyAtEveryCall(t *testing.T) {
	const tasks = 4
	runs := map[string]func(ctx context.Context, limit tick.Limit, f func(context.Context, int) (int, error)) error{
		"Run": func(ctx context.Context, limit tick.Limit, f func(context.Context, int) (int, error)) error {
			_, err := tick.Run(ctx, limit, startAll(tasks, f))
			return err
		},
		"RunAll": func(ctx context.Context, limit tick.Limit, f func(context.Context, int) (int, error)) error {
			_, err := tick.RunAll(ctx, limit, startAll(tasks, f))
			return err
		},
		"Map": func(ctx context.Context, limit tick.Limit, f func(context.Context, int) (int, error)) error {
			got, err := tick.Map(ctx, limit, "m", make([]int, tasks), f)
			if got != nil {
				return fmt.Errorf("got %v with %w", got, err)
			}
			return err
		},
	}
	for end, e := range badEnds() {
		for _, where := range []string{"TaskStart", "TaskEnd"} {
			for name, run := range runs {
				check.Bubble(t, end+" in "+where+" of "+name, func(t *testing.T) {
					for nth := range int64(tasks) {
						for limit := range tick.Limit(tasks + 1) {
							ctx := tick.WithHook(t.Context(), badHook(where, nth+1, e.f))
							err := run(ctx, limit+1, func(context.Context, int) (int, error) { return 1, nil })
							e.check(t, err)
						}
					}
				})
			}
		}
	}
}

func startAll(n int, f func(context.Context, int) (int, error)) func(context.Context, *tick.Group) (int, error) {
	return func(_ context.Context, g *tick.Group) (int, error) {
		for i := range n {
			g.Go("t", func(ctx context.Context) (int, error) { return f(ctx, i) })
		}
		return 0, nil
	}
}

// A task that ends badly does so beside tasks that wait for the cancel, and a full
// group of callers that wait for a slot.
func TestTaskEndsBadlyInAFullGroup(t *testing.T) {
	for end, e := range badEnds() {
		check.Bubble(t, end, func(t *testing.T) {
			var ended atomic.Int64
			_, err := tick.Run(t.Context(), 3, func(_ context.Context, g *tick.Group) (int, error) {
				for range 2 {
					g.Go("wait", func(ctx context.Context) (int, error) {
						defer ended.Add(1)
						<-ctx.Done()
						time.Sleep(time.Second)
						return 0, ctx.Err()
					})
				}
				g.Go("bad", func(context.Context) (int, error) { time.Sleep(time.Second); e.f(); return 0, nil })
				var callers sync.WaitGroup
				for range 5 {
					callers.Go(func() {
						_, err := g.Go("late", func(context.Context) (int, error) { t.Error("ran"); return 0, nil }).Wait()
						check.Is(t, err, tick.ErrNotStarted)
					})
				}
				callers.Wait()
				return 0, nil
			})
			e.check(t, err)
			if ended.Load() != 2 {
				t.Fatalf("Run returned when %d of 2 tasks had ended", ended.Load())
			}
		})
	}
}

// Each bad end, in each place of one Run, with a task and a cleanup that must still
// end.
func TestEveryPlaceEndsBadly(t *testing.T) {
	for end, e := range badEnds() {
		for _, place := range []string{"task", "body", "cleanup"} {
			check.Bubble(t, end+" in the "+place, func(t *testing.T) {
				var order []string
				var err error
				returned := false
				done := make(chan struct{})
				go func() {
					defer close(done)
					_, err = tick.Run(t.Context(), 2, func(_ context.Context, g *tick.Group) (int, error) {
						at := func(here string) {
							if place == here {
								e.f()
							}
						}
						g.Cleanup("first", func(context.Context) error { order = append(order, "first"); return nil })
						g.Cleanup("second", func(context.Context) error { order = append(order, "second"); at("cleanup"); return nil })
						g.Go("slow", func(context.Context) (int, error) {
							time.Sleep(time.Minute)
							order = append(order, "task")
							return 0, nil
						})
						synctest.Wait()
						g.Go("bad", func(context.Context) (int, error) { at("task"); return 0, nil })
						synctest.Wait()
						at("body")
						return 0, nil
					})
					returned = true
				}()
				<-done
				if want := []string{"task", "second", "first"}; !slices.Equal(order, want) {
					t.Fatalf("got the order %v, want %v", order, want)
				}
				if goexit := end == "Goexit" && place != "task"; goexit == returned {
					t.Fatalf("returned: %v", returned)
				}
				if returned {
					e.check(t, err)
				}
			})
		}
	}
}

func TestCleanupStartsWork(t *testing.T) {
	check.Bubble(t, "a task is a misuse, and the other cleanups run", func(t *testing.T) {
		ran := false
		_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (int, error) {
			g.Cleanup("other", func(context.Context) error { ran = true; return nil })
			g.Cleanup("starts", func(context.Context) error {
				g.Go("late", func(context.Context) (int, error) { t.Error("ran"); return 0, nil })
				return nil
			})
			return 0, nil
		})
		if p, ok := errors.AsType[*tick.PanicError](err); !ok || p.Task != "starts" || !ran {
			t.Fatalf("got %v, and the other cleanup ran: %v", err, ran)
		}
	})
	check.Bubble(t, "a loop is a misuse too", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (int, error) {
			g.Cleanup("starts", func(context.Context) error {
				tick.Loop(g, "late", tick.RestartPolicy{}, func(context.Context) error { t.Error("ran"); return tick.ErrStop })
				return nil
			})
			return 0, nil
		})
		if _, ok := errors.AsType[*tick.PanicError](err); !ok {
			t.Fatalf("got %v", err)
		}
	})
	check.Bubble(t, "another cleanup runs next", func(t *testing.T) {
		var order []int
		_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (int, error) {
			g.Cleanup("1", func(context.Context) error { order = append(order, 1); return nil })
			g.Cleanup("2", func(context.Context) error {
				order = append(order, 2)
				g.Cleanup("3", func(context.Context) error { order = append(order, 3); runtime.Gosched(); return check.ErrBoom })
				return nil
			})
			return 0, nil
		})
		check.Is(t, err, check.ErrBoom)
		if !slices.Equal(order, []int{2, 3, 1}) {
			t.Fatalf("got %v", order)
		}
	})
	check.Bubble(t, "a group of its own is fine, also after a cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		var got []int
		_, _ = tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (int, error) {
			g.Cleanup("nested", func(ctx context.Context) error {
				var err error
				got, err = tick.Map(ctx, 2, "m", []int{1, 2, 3}, func(_ context.Context, n int) (int, error) { return n, nil })
				return err
			})
			return 0, nil
		})
		if !slices.Equal(got, []int{1, 2, 3}) {
			t.Fatalf("got %v", got)
		}
	})
	check.Bubble(t, "every Goexit in a row still runs the rest", func(t *testing.T) {
		ran := 0
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (int, error) {
				for range 5 {
					g.Cleanup("exit", func(context.Context) error { ran++; runtime.Goexit(); return nil })
				}
				return 0, nil
			})
		}()
		<-done
		if ran != 5 {
			t.Fatalf("%d of 5 cleanups ran", ran)
		}
	})
}

// Each task starts the next one in its own group. With limit n, the first n tasks
// hold all the slots, and the last of them waits for one.
func TestFullGroupWaitsForItself(t *testing.T) {
	for limit := tick.Limit(1); limit <= 5; limit++ {
		check.Bubble(t, fmt.Sprint("limit ", limit), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
			defer cancel()
			start := time.Now()
			var ran atomic.Int64
			_, err := tick.Run(ctx, limit, func(_ context.Context, g *tick.Group) (int, error) {
				var next func(context.Context) (int, error)
				next = func(context.Context) (int, error) { ran.Add(1); return g.Go("next", next).Wait() }
				return next(ctx)
			})
			check.Elapsed(t, start, time.Hour)
			check.Is(t, err, context.DeadlineExceeded)
			if want := int64(limit) + 1; ran.Load() != want { // the body calls it too
				t.Fatalf("ran %d, want %d", ran.Load(), want)
			}
		})
	}
}

func TestExtremeLimits(t *testing.T) {
	check.Bubble(t, "a huge limit starts only the workers that it needs", func(t *testing.T) {
		const tasks = 20_000
		_, err := tick.Run(t.Context(), math.MaxInt, func(_ context.Context, g *tick.Group) (int, error) {
			for range tasks {
				g.Go("t", check.After(time.Second))
			}
			return 0, nil
		})
		check.Nil(t, err)
		got, err := tick.Map(t.Context(), math.MaxInt, "m", []int{1}, func(_ context.Context, n int) (int, error) {
			return n, nil
		})
		check.Nil(t, err)
		if !slices.Equal(got, []int{1}) {
			t.Fatalf("got %v", got)
		}
	})
	t.Run("a limit of the smallest number is a misuse", func(t *testing.T) {
		check.Panics(t, func() { _, _ = tick.Run(t.Context(), math.MinInt, startAll(0, nil)) })
		check.Panics(t, func() {
			_, _ = tick.Map(t.Context(), math.MinInt, "m", nil, func(_ context.Context, n int) (int, error) { return n, nil })
		})
	})
}

func TestNilFunctions(t *testing.T) {
	isPanic := func(t *testing.T, err error, task string) {
		t.Helper()
		if p, ok := errors.AsType[*tick.PanicError](err); !ok || p.Task != task {
			t.Fatalf("got %v, want a panic of %q", err, task)
		}
	}
	check.Bubble(t, "are panics of their tasks", func(t *testing.T) {
		_, err := tick.Run[int](t.Context(), 1, nil)
		isPanic(t, err, "Run")
		_, err = tick.RunAll[int](t.Context(), 1, nil)
		isPanic(t, err, "RunAll")
		_, err = tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (int, error) { return g.Go[int]("t", nil).Wait() })
		isPanic(t, err, "t")
		_, err = tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (int, error) { g.Cleanup("c", nil); return 0, nil })
		isPanic(t, err, "c")
		_, err = tick.Map[int, int](t.Context(), 1, "m", []int{1}, nil)
		isPanic(t, err, "m[0]")
	})
	check.Bubble(t, "are never called without items", func(t *testing.T) {
		got, err := tick.Map[int, int](t.Context(), 1, "m", nil, nil)
		check.Nil(t, err)
		if got == nil || len(got) != 0 {
			t.Fatalf("got %v", got)
		}
	})
	check.Bubble(t, "of a hook are allowed", func(t *testing.T) {
		for _, h := range []*tick.Hook{nil, {}, {TaskStart: func(context.Context, tick.TaskInfo) context.Context { return nil }}} {
			ctx := tick.WithHook(t.Context(), h)
			_, err := tick.Map(ctx, 1, "m", []int{1}, func(ctx context.Context, n int) (int, error) { return n, ctx.Err() })
			check.Nil(t, err)
		}
	})
}

type empty struct{}

func TestZeroSizeTypes(t *testing.T) {
	// Every element of such a slice has the same address.
	check.Bubble(t, "Map", func(t *testing.T) {
		var calls atomic.Int64
		got, err := tick.Map(t.Context(), 4, "m", make([]empty, 1000), func(context.Context, empty) (empty, error) {
			calls.Add(1)
			return empty{}, nil
		})
		check.Nil(t, err)
		if len(got) != 1000 || calls.Load() != 1000 {
			t.Fatalf("%d results, %d calls", len(got), calls.Load())
		}
	})
	check.Bubble(t, "Map over more items than any memory holds", func(t *testing.T) {
		var calls atomic.Int64
		_, err := tick.Map(t.Context(), 8, "m", make([]empty, math.MaxInt), func(context.Context, empty) (empty, error) {
			if calls.Add(1) == 1000 {
				return empty{}, check.ErrBoom
			}
			return empty{}, nil
		})
		check.Is(t, err, check.ErrBoom)
	})
	check.Bubble(t, "Go", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 2, func(_ context.Context, g *tick.Group) (empty, error) {
			for range 100 {
				a, b := g.Go("a", check.Value(empty{})), g.Go("b", check.Value([0]int{}))
				if _, err := a.Wait(); err != nil {
					return empty{}, err
				}
				if _, err := b.Wait(); err != nil {
					return empty{}, err
				}
			}
			return empty{}, nil
		})
		check.Nil(t, err)
	})
}

func TestMapDoesNotShareMemory(t *testing.T) {
	check.Bubble(t, "with its items", func(t *testing.T) {
		array := [6]int{1, 2, 3, 100, 100, 100}
		items := array[:3] // with room behind it
		got, err := tick.Map(t.Context(), 2, "m", items, func(_ context.Context, n int) (int, error) { return -n, nil })
		check.Nil(t, err)
		got = append(got, 7, 8)
		got[0] = 9
		if array != [6]int{1, 2, 3, 100, 100, 100} {
			t.Fatalf("the items changed: %v", array)
		}
	})
	check.Bubble(t, "with a second Map", func(t *testing.T) {
		double := func(_ context.Context, n []int) ([]int, error) { return append(n, n...), nil }
		items := [][]int{{1}, {2}}
		a, err := tick.Map(t.Context(), 2, "m", items, double)
		check.Nil(t, err)
		b, err := tick.Map(t.Context(), 2, "m", items, double)
		check.Nil(t, err)
		a[0][0] = 9
		if b[0][0] != 1 || items[0][0] != 1 {
			t.Fatalf("got %v and %v", b, items)
		}
	})
}

// nilError is an error whose nil pointer is a value that is not nil.
type nilError struct{}

func (*nilError) Error() string { return "typed nil" }

func TestStrangeErrors(t *testing.T) {
	var typed *nilError
	wrapped := fmt.Errorf("a: %w", errors.Join(check.ErrBoom, fmt.Errorf("b: %w", check.ErrBoom)))
	for name, want := range map[string]error{
		"a nil pointer":                typed,
		"one that wraps another twice": wrapped,
		"the end of another context":   context.Canceled,
		"a wrapped end":                fmt.Errorf("query: %w", context.DeadlineExceeded),
		"ErrStop outside a loop":       tick.ErrStop,
		"a panic of somebody else":     &tick.PanicError{Task: "x", Value: 1},
		"no value in a join":           errors.Join(nil, check.ErrBoom),
	} {
		check.Bubble(t, name, func(t *testing.T) {
			_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (int, error) { return g.Go("t", check.Failure(want)).Wait() })
			if err != want {
				t.Errorf("Run returned %v", err)
			}
			_, err = tick.RunAll(t.Context(), 1, func(_ context.Context, g *tick.Group) (int, error) { return g.Go("t", check.Failure(want)).Wait() })
			if err != want {
				t.Errorf("RunAll returned %v", err)
			}
			_, err = tick.Map(t.Context(), 1, "m", []int{1}, func(context.Context, int) (int, error) { return 0, want })
			if err != want {
				t.Errorf("Map returned %v", err)
			}
		})
	}
}

// Many goroutines of one task call Go and Wait while the group fails.
func TestGoFromManyGoroutines(t *testing.T) {
	check.Bubble(t, "each task has one end", func(t *testing.T) {
		for failAt := range int64(20) {
			var ran, refused, calls atomic.Int64
			_, err := tick.Run(t.Context(), 4, func(_ context.Context, g *tick.Group) (int, error) {
				return g.Go("outer", func(context.Context) (int, error) {
					var callers sync.WaitGroup
					for range 8 {
						callers.Go(func() {
							for range 5 {
								_, err := g.Go("inner", func(context.Context) (int, error) {
									runtime.Gosched()
									ran.Add(1)
									if calls.Add(1) == failAt {
										return 0, check.ErrBoom
									}
									return 0, nil
								}).Wait()
								if errors.Is(err, tick.ErrNotStarted) {
									refused.Add(1)
								}
							}
						})
					}
					callers.Wait()
					return 0, nil
				}).Wait()
			})
			if failAt > 0 {
				check.Is(t, err, check.ErrBoom)
			} else {
				check.Nil(t, err)
			}
			if ran.Load()+refused.Load() != 40 {
				t.Fatalf("%d ran and %d were refused, want 40 in all", ran.Load(), refused.Load())
			}
		}
	})
}

func TestTaskAfterRun(t *testing.T) {
	check.Bubble(t, "keeps its result for every reader", func(t *testing.T) {
		var task *tick.Task[int]
		_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (int, error) {
			task = g.Go("t", check.After(time.Second))
			return 0, nil
		})
		check.Nil(t, err)
		ended, cancel := context.WithCancel(t.Context())
		cancel()
		var readers sync.WaitGroup
		for range 10 {
			readers.Go(func() {
				if v, err := task.WaitContext(ended); v != 1 || err != nil { // it has ended, so nobody waits
					t.Errorf("got %d, %v", v, err)
				}
			})
		}
		readers.Wait()
	})
}

// The callers look for a slot at the same moment. This test has no bubble, which
// would not make that more likely.
func TestLimitWithManyCallers(t *testing.T) {
	for i := range 20_000 {
		limit := int64(1 + i%2)
		var running atomic.Int64
		_, err := tick.Run(t.Context(), tick.Limit(limit), func(_ context.Context, g *tick.Group) (int, error) {
			var ready, callers sync.WaitGroup
			var release atomic.Bool
			for range 4 {
				ready.Add(1)
				callers.Go(func() {
					ready.Done()
					for !release.Load() { // to wake up from a channel takes longer than takeSlot
						runtime.Gosched()
					}
					g.Go("t", func(context.Context) (int, error) {
						defer running.Add(-1)
						if n := running.Add(1); n > limit {
							return 0, fmt.Errorf("%d tasks at once, limit %d", n, limit)
						}
						for range 20 { // much shorter than any sleep
							runtime.Gosched()
						}
						return 0, nil
					})
				})
			}
			ready.Wait()
			release.Store(true)
			callers.Wait()
			return 0, nil
		})
		check.Nil(t, err)
	}
}

// No task ends before all have started, and there are more of them than CPUs. So each
// one needs a worker of its own.
func TestEachTaskGetsAWorker(t *testing.T) {
	const tasks = 300
	for _, warm := range []int{0, 50} { // after tiny tasks, the group calls fewer workers at once
		check.Bubble(t, fmt.Sprint("after ", warm, " tiny tasks"), func(t *testing.T) {
			_, err := tick.Run(t.Context(), tasks, func(_ context.Context, g *tick.Group) (int, error) {
				for range warm {
					g.Go("tiny", check.Value(1))
				}
				var started atomic.Int64
				all := make(chan struct{})
				for range tasks {
					g.Go("waits", func(context.Context) (int, error) {
						if started.Add(1) == tasks {
							close(all)
						}
						<-all
						return 0, nil
					})
				}
				return 0, nil
			})
			check.Nil(t, err)
		})
	}
}
