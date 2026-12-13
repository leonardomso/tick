package group_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"weak"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/group"
)

// cancelAfter returns a context with hook that ends after d, and not through a deadline.
func cancelAfter(t *testing.T, d time.Duration, hook *tick.Hook) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), hook))
	timer := time.AfterFunc(d, cancel)
	t.Cleanup(func() { timer.Stop(); cancel() })
	return ctx
}

// ignoring starts a task for each duration, which ignores its context for that time.
func ignoring(durations ...time.Duration) func(context.Context, *tick.Group) (check.None, error) {
	return func(_ context.Context, g *tick.Group) (check.None, error) {
		for _, d := range durations {
			g.Go(d.String(), check.After(d))
		}
		return check.None{}, nil
	}
}

func TestStuck(t *testing.T) {
	check.Bubble(t, "each task is reported once, 10 seconds after the end of the parent", func(t *testing.T) {
		stuck := check.NewStuck()
		start := time.Now()
		_, err := tick.Run(cancelAfter(t, 3*time.Second, stuck.Hook()), tick.NoLimit,
			ignoring(time.Second, 5*time.Second, 12*time.Second, 14*time.Second, time.Hour, 2*time.Hour))
		check.Nil(t, err)
		check.Elapsed(t, start, 2*time.Hour) // tick still waits
		stuck.Got(t, "14s at 13s", "1h0m0s at 13s", "2h0m0s at 13s")
	})

	check.Bubble(t, "with more tasks than the limit", func(t *testing.T) {
		stuck := check.NewStuck()
		_, err := tick.Run(cancelAfter(t, time.Second, stuck.Hook()), 2, ignoring(time.Hour, time.Minute, time.Hour))
		check.Is(t, err, context.Canceled)
		stuck.Got(t, "1h0m0s at 11s", "1m0s at 11s")
	})

	check.Bubble(t, "after a failure and after a panic", func(t *testing.T) {
		for name, run := range map[string]func(context.Context, *testing.T) error{
			"failure": func(ctx context.Context, _ *testing.T) error {
				_, err := tick.Run(ctx, 3, func(_ context.Context, g *tick.Group) (check.None, error) {
					g.Go("slow", check.After(time.Minute))
					g.Go("bad", func(context.Context) (int, error) { time.Sleep(2 * time.Second); return 0, check.ErrBoom })
					return check.None{}, nil
				})
				return err
			},
			"failure of the body": func(ctx context.Context, _ *testing.T) error {
				_, err := tick.Run(ctx, 3, func(_ context.Context, g *tick.Group) (check.None, error) {
					g.Go("slow", check.After(time.Minute))
					time.Sleep(2 * time.Second)
					return check.None{}, check.ErrBoom
				})
				return err
			},
			"panic": func(ctx context.Context, _ *testing.T) error {
				_, err := tick.RunAll(ctx, 3, func(_ context.Context, g *tick.Group) (check.None, error) {
					g.Go("slow", check.After(time.Minute))
					g.Go("bad", func(context.Context) (int, error) { time.Sleep(2 * time.Second); panic(check.ErrBoom) })
					return check.None{}, nil
				})
				return err
			},
		} {
			stuck := check.NewStuck()
			if run(tick.WithHook(t.Context(), stuck.Hook()), t) == nil {
				t.Fatalf("%s: no error", name)
			}
			stuck.Got(t, "slow at 12s")
		}
	})

	check.Bubble(t, "not without a cancel", func(t *testing.T) {
		stuck := check.NewStuck()
		ctx := tick.WithHook(t.Context(), stuck.Hook())
		_, err := tick.Run(ctx, 3, ignoring(time.Hour, 2*time.Hour))
		check.Nil(t, err)
		_, err = tick.RunAll(ctx, 3, func(_ context.Context, g *tick.Group) (check.None, error) { // an error cancels nothing here
			g.Go("slow", check.After(time.Hour))
			return check.None{}, check.ErrBoom
		})
		check.Is(t, err, check.ErrBoom)
		stuck.Got(t)
	})

	check.Bubble(t, "not for a task that ends with its cancel", func(t *testing.T) {
		stuck := check.NewStuck()
		_, err := tick.Run(cancelAfter(t, time.Second, stuck.Hook()), 3, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("good", check.UntilCanceled)
			g.Go("slow", func(ctx context.Context) (int, error) {
				<-ctx.Done()
				time.Sleep(10*time.Second - 1)
				return 0, ctx.Err()
			})
			return check.None{}, nil
		})
		check.Is(t, err, context.Canceled)
		time.Sleep(time.Minute)
		stuck.Got(t)
	})

	check.Bubble(t, "the time starts when the body has returned", func(t *testing.T) {
		stuck := check.NewStuck()
		_, err := tick.Run(cancelAfter(t, time.Second, stuck.Hook()), 3, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("slow", check.After(time.Hour))
			time.Sleep(time.Minute) // the body ignores the cancel too, and tick cannot name it
			return check.None{}, nil
		})
		check.Nil(t, err)
		stuck.Got(t, "slow at 1m10s")
	})

	check.Bubble(t, "each owner names its own task", func(t *testing.T) {
		stuck := check.NewStuck()
		_, err := tick.Run(cancelAfter(t, time.Second, stuck.Hook()), 1, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("outer", func(ctx context.Context) (check.None, error) {
				return tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (check.None, error) {
					g.Go("inner", check.After(time.Hour))
					return check.None{}, nil
				})
			})
			return check.None{}, nil
		})
		check.Nil(t, err)
		stuck.Got(t, "outer at 11s", "inner at 11s")
	})

	check.Bubble(t, "a task that other tasks started", func(t *testing.T) {
		stuck := check.NewStuck()
		_, err := tick.Run(cancelAfter(t, 5*time.Second, stuck.Hook()), 4, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("first", func(context.Context) (int, error) {
				g.Go("second", check.After(time.Hour))
				time.Sleep(2 * time.Second)
				runtime.Goexit() // another worker takes over
				return 0, nil
			})
			return check.None{}, nil
		})
		check.Is(t, err, tick.ErrGoexit)
		stuck.Got(t, "second at 12s")
	})
}

// TestStuckList ends tasks in many orders, and looks at the ones that remain.
func TestStuckList(t *testing.T) {
	check.Bubble(t, "has exactly the tasks that run", func(t *testing.T) {
		for gone := range 1 << 5 {
			stuck := check.NewStuck()
			names := []string{"a", "b", "c", "d", "e"}
			var want []string
			release := make(chan struct{})
			ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), stuck.Hook()))
			time.AfterFunc(time.Minute, func() { close(release) })
			_, err := tick.Run(ctx, 5, func(_ context.Context, g *tick.Group) (check.None, error) {
				for i, name := range names {
					ends := gone&(1<<i) != 0
					if !ends {
						want = append(want, name+" at 11s")
					}
					g.Go(name, func(context.Context) (int, error) {
						if ends {
							time.Sleep(time.Duration(i*7%5) * time.Millisecond)
						} else {
							<-release
						}
						return 0, nil
					})
				}
				time.Sleep(time.Second)
				cancel()
				return check.None{}, nil
			})
			check.Nil(t, err)
			stuck.Got(t, want...)
		}
	})
}

func TestStuckCollect(t *testing.T) {
	check.Bubble(t, "Collect and CollectAll", func(t *testing.T) {
		start := func(_ context.Context, c *tick.Collector[int]) error {
			c.Go("slow", check.After(time.Minute))
			c.Go("good", check.UntilCanceled)
			return nil
		}
		stuck := check.NewStuck()
		_, err := tick.Collect(cancelAfter(t, time.Second, stuck.Hook()), 2, start)
		check.Is(t, err, context.Canceled)
		stuck.Got(t, "slow at 11s")

		stuck = check.NewStuck()
		_, err = tick.CollectAll(cancelAfter(t, time.Second, stuck.Hook()), 2, start)
		check.Is(t, err, context.Canceled)
		stuck.Got(t, "slow at 11s")
	})

	check.Bubble(t, "a task without a function still panics", func(t *testing.T) {
		results, err := tick.CollectAll(t.Context(), 1, func(_ context.Context, c *tick.Collector[int]) error {
			c.Go("nil", nil)
			return nil
		})
		if _, ok := errors.AsType[*core.PanicError](err); !ok || len(results) != 1 || results[0].Err == nil {
			t.Fatalf("got %v, %v", results, err)
		}
	})
}

func TestStuckAfter(t *testing.T) {
	for after, want := range map[time.Duration][]string{
		0:                        {"1h0m0s at 11s"},
		time.Nanosecond:          {"1h0m0s at 1.000000001s"},
		time.Minute:              {"1h0m0s at 1m1s"},
		time.Hour:                nil,
		time.Duration(1<<63 - 1): nil,
		-1:                       nil,
	} {
		check.Bubble(t, after.String(), func(t *testing.T) {
			logs := check.CaptureLogs(t)
			stuck := check.NewStuck()
			hook := stuck.Hook()
			hook.StuckAfter = after
			_, err := tick.Run(cancelAfter(t, time.Second, hook), 1, ignoring(time.Hour))
			check.Nil(t, err)
			stuck.Got(t, want...)

			hook.Stuck = nil // then the log has it
			_, err = tick.Run(cancelAfter(t, time.Second, hook), 1, ignoring(time.Hour))
			check.Nil(t, err)
			if logs.Count() != len(want) {
				t.Fatalf("got %d messages, want %d", logs.Count(), len(want))
			}
		})
	}

	check.Bubble(t, "without a hook, the log has it after 10 seconds", func(t *testing.T) {
		logs := check.CaptureLogs(t)
		_, err := tick.Run(cancelAfter(t, time.Second, nil), 2, func(_ context.Context, g *tick.Group) (check.None, error) {
			g.Go("slow", check.After(time.Hour))
			time.AfterFunc(11*time.Second-1, func() {
				if logs.Count() != 0 {
					t.Error("too early")
				}
			})
			time.AfterFunc(11*time.Second+1, func() {
				if logs.Count() != 1 {
					t.Error("too late")
				}
			})
			return check.None{}, nil
		})
		check.Nil(t, err)
		if logs.Count() != 1 {
			t.Fatalf("got %d messages", logs.Count())
		}
	})
}

// TestHostileStuck has functions Stuck that do not return as they should.
func TestHostileStuck(t *testing.T) {
	for name, bad := range map[string]func(){
		"panics":       func() { panic("stuck") },
		"calls Goexit": runtime.Goexit,
	} {
		check.Bubble(t, name, func(t *testing.T) {
			logs := check.CaptureLogs(t)
			var calls atomic.Int32
			hook := &tick.Hook{Stuck: func(context.Context, tick.TaskInfo) { calls.Add(1); bad() }}
			start := time.Now()
			_, err := tick.Run(cancelAfter(t, time.Second, hook), 3, ignoring(time.Minute, time.Minute, time.Minute))
			check.Nil(t, err)
			check.Elapsed(t, start, time.Minute)
			if calls.Load() != 3 {
				t.Fatalf("Stuck had %d calls, want one for each task", calls.Load())
			}
			want := 0
			if name == "panics" {
				want = 6 // for each task, the report and the panic
			}
			if logs.Count() != want {
				t.Fatalf("got %d messages, want %d", logs.Count(), want)
			}
		})
	}

	check.Bubble(t, "blocks, and Run waits for it", func(t *testing.T) {
		release, returned := make(chan struct{}), make(chan struct{})
		var ended atomic.Bool
		hook := &tick.Hook{Stuck: func(context.Context, tick.TaskInfo) { <-release; ended.Store(true) }}
		go func() {
			defer close(returned)
			_, err := tick.Run(cancelAfter(t, time.Second, hook), 1, ignoring(20*time.Second))
			if err != nil || !ended.Load() {
				t.Errorf("got %v, and Stuck has ended: %v", err, ended.Load())
			}
		}()
		time.Sleep(time.Minute)
		synctest.Wait()
		select {
		case <-returned:
			t.Error("Run returned while Stuck still ran")
		default:
		}
		close(release)
		<-returned
	})
}

func TestStuckContext(t *testing.T) {
	check.Bubble(t, "has the values and the cause", func(t *testing.T) {
		type key struct{}
		ctx, cancel := context.WithCancelCause(context.WithValue(t.Context(), key{}, "v"))
		called := false
		ctx = tick.WithHook(ctx, &tick.Hook{Stuck: func(ctx context.Context, _ tick.TaskInfo) {
			called = true
			check.Is(t, context.Cause(ctx), check.ErrBoom)
			if ctx.Value(key{}) != "v" {
				t.Error("no values")
			}
		}})
		time.AfterFunc(time.Second, func() { cancel(check.ErrBoom) })
		_, err := tick.Run(ctx, 1, ignoring(time.Minute))
		check.Nil(t, err)
		if !called {
			t.Fatal("not called")
		}
	})
}

// TestFinishWaitsForUsers has a user of the group that is no task, and that leaves last.
func TestFinishWaitsForUsers(t *testing.T) {
	check.Bubble(t, "Finish returns when it has left", func(t *testing.T) {
		g := group.New(t.Context(), 1, false)
		g.Enter()
		start := time.Now()
		time.AfterFunc(time.Minute, g.Leave)
		check.Nil(t, g.Finish(nil))
		check.Elapsed(t, start, time.Minute)
	})
}

// TestKeptTask keeps one task, which must not keep the results of the tasks beside it.
func TestKeptTask(t *testing.T) {
	var kept *tick.Task[*[1 << 20]byte]
	var others []weak.Pointer[[1 << 20]byte]
	for _, order := range [][]int{{1, 2, 3}, {2, 1, 3}, {3, 2, 1}, {2, 3, 1}} { // the one that is kept is the second
		check.Bubble(t, fmt.Sprint(order), func(t *testing.T) {
			others = nil
			_, err := tick.Run(t.Context(), 3, func(_ context.Context, g *tick.Group) (check.None, error) {
				var tasks []*tick.Task[*[1 << 20]byte]
				for _, seconds := range order {
					tasks = append(tasks, g.Go("t", func(context.Context) (*[1 << 20]byte, error) {
						time.Sleep(time.Duration(seconds) * time.Second)
						return new([1 << 20]byte), nil
					}))
				}
				kept = tasks[1]
				for _, task := range []*tick.Task[*[1 << 20]byte]{tasks[0], tasks[2]} {
					result, _ := task.Wait()
					others = append(others, weak.Make(result))
				}
				return check.None{}, nil
			})
			check.Nil(t, err)
		})
		runtime.GC() //nolint:revive // the test asks what is still in use
		for _, other := range others {
			if other.Value() != nil {
				t.Errorf("%v: the task keeps the result of another one", order)
			}
		}
		runtime.KeepAlive(kept)
	}
}
