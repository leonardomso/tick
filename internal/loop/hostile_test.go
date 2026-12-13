package loop_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

type starter = func(g *tick.Group, policy tick.RestartPolicy, f func(context.Context) error)

// starters are Loop and Every with the same parameters.
func starters() map[string]starter {
	return map[string]starter{
		"Loop": func(g *tick.Group, policy tick.RestartPolicy, f func(context.Context) error) {
			tick.Loop(g, "l", policy, f)
		},
		"Every": func(g *tick.Group, policy tick.RestartPolicy, f func(context.Context) error) {
			tick.Every(g, "l", time.Second, policy, f)
		},
	}
}

func repeat(ctx context.Context, start starter, policy tick.RestartPolicy, f func(context.Context) error) error {
	_, err := tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (check.None, error) {
		start(g, policy, f)
		return check.None{}, nil
	})
	return err
}

// Each function of the hook ends badly at each call. Every panic must be in the
// error or in a report, and the loop must end.
func TestLoopHookEndsBadly(t *testing.T) {
	const calls = 4
	for name, start := range starters() {
		for _, where := range []string{"TaskStart", "TaskEnd"} {
			check.Bubble(t, name+" with a panic in "+where, func(t *testing.T) {
				for nth := range calls {
					for budget := range 2 {
						var r check.Reports
						seen := 0
						count := func() {
							if seen++; seen == nth+1 {
								panic("hook")
							}
						}
						hook := r.Hook()
						if where == "TaskStart" {
							hook.TaskStart = func(ctx context.Context, _ tick.TaskInfo) context.Context { count(); return ctx }
						} else {
							hook.TaskEnd = func(context.Context, tick.TaskInfo, error) { count() }
						}
						n := 0
						err := repeat(tick.WithHook(t.Context(), hook), start, tick.RestartPolicy{MaxPanics: budget}, func(context.Context) error {
							if n++; n == calls {
								return tick.ErrStop
							}
							return nil
						})
						if budget == 0 {
							check.PanicError(t, err, "l", "hook")
						} else {
							check.Nil(t, err)
						}
						if r.Count() != budget {
							t.Fatalf("call %d, budget %d: %d reports", nth, budget, r.Count())
						}
					}
				}
			})
			check.Bubble(t, name+" with Goexit in "+where, func(t *testing.T) {
				for nth := range calls {
					seen := 0
					count := func() {
						if seen++; seen == nth+1 {
							runtime.Goexit()
						}
					}
					hook := &tick.Hook{}
					if where == "TaskStart" {
						hook.TaskStart = func(ctx context.Context, _ tick.TaskInfo) context.Context { count(); return ctx }
					} else {
						hook.TaskEnd = func(context.Context, tick.TaskInfo, error) { count() }
					}
					err := repeat(tick.WithHook(t.Context(), hook), start, tick.RestartPolicy{MaxPanics: 9}, func(context.Context) error { return nil })
					check.Is(t, err, tick.ErrGoexit)
				}
			})
		}
		check.Bubble(t, name+" with a panic or Goexit in Panicked", func(t *testing.T) {
			check.CaptureLogs(t)
			for _, bad := range []func(){func() { panic("hook") }, runtime.Goexit} {
				calls := 0
				hook := &tick.Hook{Panicked: func(context.Context, *tick.PanicError) { bad() }}
				err := repeat(tick.WithHook(t.Context(), hook), start, tick.RestartPolicy{MaxPanics: 1}, func(context.Context) error {
					if calls++; calls == 1 {
						panic("p")
					}
					return tick.ErrStop
				})
				if err != nil { // after Goexit the loop cannot continue, so the group fails
					check.PanicError(t, err, "l", "p")
				}
			}
		})
	}
}

func TestLoopFailsAndTaskEndPanics(t *testing.T) {
	for name, start := range starters() {
		check.Bubble(t, name+" does not lose the failure", func(t *testing.T) {
			var r check.Reports
			hook := r.Hook()
			hook.TaskEnd = func(context.Context, tick.TaskInfo, error) { panic("end") }
			calls := 0
			err := repeat(tick.WithHook(t.Context(), hook), start, tick.RestartPolicy{MaxPanics: 1}, func(context.Context) error {
				if calls++; calls == 1 {
					return check.ErrBoom
				}
				return tick.ErrStop
			})
			check.Is(t, err, check.ErrBoom)
			check.PanicError(t, err, "l", "end")
			if calls != 1 || r.Count() != 0 {
				t.Fatalf("%d calls, %d reports", calls, r.Count())
			}
		})
	}
}

// The loop returns the same error as the failure that cancels the group. That is an
// echo, but the panic of TaskEnd is not.
func TestTaskEndPanicsAfterAnEcho(t *testing.T) {
	for name, start := range starters() {
		check.Bubble(t, name, func(t *testing.T) {
			hook := &tick.Hook{TaskEnd: func(ctx context.Context, task tick.TaskInfo, _ error) {
				if task.Name == "l" {
					<-ctx.Done()
					panic("end")
				}
			}}
			_, err := tick.Run(tick.WithHook(t.Context(), hook), 2, func(_ context.Context, g *tick.Group) (check.None, error) {
				start(g, tick.RestartPolicy{}, func(context.Context) error { return check.ErrBoom })
				g.Go("bad", func(context.Context) (int, error) { time.Sleep(time.Second); return 0, check.ErrBoom })
				return check.None{}, nil
			})
			check.Is(t, err, check.ErrBoom)
			check.PanicError(t, err, "l", "end")
		})
	}
}

func TestLoopNilFunction(t *testing.T) {
	for name, start := range starters() {
		check.Bubble(t, name, func(t *testing.T) {
			var r check.Reports
			err := repeat(tick.WithHook(t.Context(), r.Hook()), start, tick.RestartPolicy{MaxPanics: 3}, nil)
			if _, ok := errors.AsType[*tick.PanicError](err); !ok || r.Count() != 3 {
				t.Fatalf("got %v and %d reports", err, r.Count())
			}
		})
	}
}

func TestLoopExtremePolicies(t *testing.T) {
	for name, start := range starters() {
		check.Bubble(t, name+" never gives up with the largest budget", func(t *testing.T) {
			var r check.Reports
			calls := 0
			policy := tick.RestartPolicy{
				MaxPanics:  math.MaxInt,
				ResetAfter: math.MaxInt64,
				Backoff:    tick.Backoff{Min: time.Microsecond, Max: time.Microsecond},
			}
			err := repeat(tick.WithHook(t.Context(), r.Hook()), start, policy, func(context.Context) error {
				if calls++; calls > 100 {
					return tick.ErrStop
				}
				panic(calls)
			})
			check.Nil(t, err)
			if r.Count() != 100 {
				t.Fatalf("%d reports", r.Count())
			}
		})
		check.Bubble(t, name+" ignores negative durations", func(t *testing.T) {
			var r check.Reports
			calls := 0
			policy := tick.RestartPolicy{MaxPanics: 1, ResetAfter: math.MinInt64, Backoff: tick.Backoff{Min: math.MinInt64, Max: math.MinInt64}}
			err := repeat(tick.WithHook(t.Context(), r.Hook()), start, policy, func(context.Context) error { calls++; panic("p") })
			check.PanicError(t, err, "l", "p")
			if calls != 2 {
				t.Fatalf("%d calls", calls)
			}
		})
	}
	check.Bubble(t, "Every with the shortest interval", func(t *testing.T) {
		calls := 0
		check.Nil(t, everyRun(t.Context(), time.Microsecond, tick.RestartPolicy{}, func(context.Context) error {
			if calls++; calls == 100 {
				return tick.ErrStop
			}
			time.Sleep(time.Second)
			return nil
		}))
	})
	check.Bubble(t, "Every with the longest interval ends with its context", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		calls := 0
		check.Nil(t, everyRun(ctx, math.MaxInt64, tick.RestartPolicy{}, func(context.Context) error { calls++; return nil }))
		if calls != 1 {
			t.Fatalf("%d calls", calls)
		}
	})
}

// A loop in a group that fails, and a loop that starts tasks in its own full group.
func TestLoopInItsGroup(t *testing.T) {
	for name, start := range starters() {
		check.Bubble(t, name+" ends when a task fails", func(t *testing.T) {
			_, err := tick.Run(t.Context(), 2, func(_ context.Context, g *tick.Group) (check.None, error) {
				start(g, tick.RestartPolicy{}, func(ctx context.Context) error {
					select {
					case <-ctx.Done():
						return fmt.Errorf("stopped: %w", context.Cause(ctx))
					case <-time.After(time.Second):
						return nil
					}
				})
				g.Go("bad", func(context.Context) (int, error) { time.Sleep(time.Minute); return 0, check.ErrBoom })
				return check.None{}, nil
			})
			if err != check.ErrBoom {
				t.Fatalf("got %v", err)
			}
		})
		check.Bubble(t, name+" that fills its group is freed by a cancel", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			var inner atomic.Int64
			_, err := tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (check.None, error) {
				start(g, tick.RestartPolicy{}, func(context.Context) error {
					_, err := g.Go("inner", func(context.Context) (int, error) { inner.Add(1); return 0, nil }).Wait()
					return err
				})
				return check.None{}, nil
			})
			check.Is(t, err, context.DeadlineExceeded)
			if inner.Load() != 0 {
				t.Fatal("the inner task ran without a slot")
			}
		})
		check.Bubble(t, name+" that a cancel reaches first never calls", func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			err := repeat(ctx, start, tick.RestartPolicy{}, func(context.Context) error { t.Error("called"); return nil })
			check.Nil(t, err) // a cancel is a normal end
		})
	}
}

// The loop ends normally, but the task beside it was cut.
func TestLoopAndATaskThatACancelReachesFirst(t *testing.T) {
	for name, start := range starters() {
		check.Bubble(t, name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			_, err := tick.Run(ctx, 2, func(_ context.Context, g *tick.Group) (check.None, error) {
				start(g, tick.RestartPolicy{}, func(context.Context) error { t.Error("called"); return nil })
				g.Go("t", check.Value(1))
				return check.None{}, nil
			})
			check.Is(t, err, context.Canceled)
		})
	}
}

// A full group has no slot for the loop before the cancel.
func TestLoopCanceledWhileItWaitsForASlot(t *testing.T) {
	for name, start := range starters() {
		check.Bubble(t, name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			time.AfterFunc(time.Second, cancel)
			_, err := tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (check.None, error) {
				g.Go("t", check.After(2*time.Second))
				start(g, tick.RestartPolicy{}, func(context.Context) error { t.Error("called"); return nil })
				return check.None{}, nil
			})
			check.Nil(t, err)
		})
	}
}

func TestLoopCanceledBeforeItsWorkerRuns(t *testing.T) {
	// With one processor, the worker cannot run before the body waits.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	for name, start := range starters() {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			_, err := tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (check.None, error) {
				start(g, tick.RestartPolicy{}, func(context.Context) error { t.Error("called"); return nil })
				cancel()
				return check.None{}, nil
			})
			check.Nil(t, err)
		})
	}
}
