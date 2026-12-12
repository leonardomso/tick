package tick_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

func TestLoop(t *testing.T) {
	run := func(ctx context.Context, policy tick.RestartPolicy, f func(context.Context) error) error {
		_, err := tick.Run(ctx, 1, func(g *tick.Group) (check.None, error) {
			tick.Loop(g, "loop", policy, f)
			return check.None{}, nil
		})
		return err
	}

	check.Bubble(t, "repeats until ErrStop", func(t *testing.T) {
		calls := 0
		err := run(t.Context(), tick.RestartPolicy{}, func(context.Context) error {
			if calls++; calls == 5 {
				return fmt.Errorf("enough: %w", tick.ErrStop)
			}
			return nil
		})
		check.Nil(t, err)
		if calls != 5 {
			t.Fatalf("called %d times", calls)
		}
	})

	check.Bubble(t, "a cancel is a normal end", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		check.Nil(t, run(ctx, tick.RestartPolicy{}, func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }))
	})

	check.Bubble(t, "restarts after a panic with a backoff, and reports it", func(t *testing.T) {
		var r check.Reports
		calls := 0
		start := time.Now()
		policy := tick.RestartPolicy{MaxPanics: 2, Backoff: tick.Backoff{Min: time.Second}}
		err := run(tick.WithHook(t.Context(), r.Hook()), policy, func(context.Context) error {
			if calls++; calls <= 2 {
				panic(calls)
			}
			return tick.ErrStop
		})
		check.Nil(t, err)
		if r.Count() != 2 || calls != 3 {
			t.Fatalf("%d reports, %d calls", r.Count(), calls)
		}
		if d := time.Since(start); d < 1500*time.Millisecond || d > 3*time.Second {
			t.Fatalf("waited %v", d)
		}
	})

	check.Bubble(t, "gives up after too many panics", func(t *testing.T) {
		var r check.Reports
		calls := 0
		err := run(tick.WithHook(t.Context(), r.Hook()), tick.RestartPolicy{MaxPanics: 2}, func(context.Context) error { calls++; panic("p") })
		check.PanicError(t, err, "loop", "p")
		if calls != 3 || r.Count() != 2 {
			t.Fatalf("%d calls, %d reports", calls, r.Count())
		}
	})

	check.Bubble(t, "forgets old panics after ResetAfter", func(t *testing.T) {
		var r check.Reports
		calls := 0
		err := run(tick.WithHook(t.Context(), r.Hook()), tick.RestartPolicy{MaxPanics: 1, ResetAfter: time.Minute}, func(context.Context) error {
			if calls++; calls > 5 {
				return tick.ErrStop
			}
			time.Sleep(time.Minute)
			panic("p")
		})
		check.Nil(t, err)
		if r.Count() != 5 {
			t.Fatalf("%d reports", r.Count())
		}
	})

	check.Bubble(t, "an error fails the group", func(t *testing.T) {
		if err := run(t.Context(), tick.RestartPolicy{MaxPanics: 9}, func(context.Context) error { return check.ErrBoom }); err != check.ErrBoom {
			t.Fatalf("got %v", err)
		}
	})

	t.Run("logs a panic without a hook", func(t *testing.T) {
		l := check.CaptureLogs(t)
		synctest.Test(t, func(t *testing.T) {
			calls := 0
			check.Nil(t, run(t.Context(), tick.RestartPolicy{MaxPanics: 1}, func(context.Context) error {
				if calls++; calls == 1 {
					panic("p")
				}
				return tick.ErrStop
			}))
		})
		if l.Count() != 1 {
			t.Fatalf("logged %d times", l.Count())
		}
	})

	// Loop panics in the function passed to Run, which returns that as an error.
	if _, ok := errors.AsType[*tick.PanicError](run(t.Context(), tick.RestartPolicy{MaxPanics: -1}, nil)); !ok {
		t.Fatal("a negative MaxPanics was accepted")
	}
}

func TestEveryExtremeDurations(t *testing.T) {
	const year = 365 * 24 * time.Hour
	calls := func(t *testing.T, interval time.Duration, policy tick.RestartPolicy, f func()) int {
		n := 0
		var r check.Reports
		ctx, cancel := context.WithTimeout(tick.WithHook(t.Context(), r.Hook()), 200*year)
		defer cancel()
		_, _ = tick.Run(ctx, 1, func(g *tick.Group) (check.None, error) {
			tick.Every(g, "e", interval, policy, func(context.Context) error {
				if n++; n > 5 {
					return tick.ErrStop
				}
				f()
				return nil
			})
			return check.None{}, nil
		})
		return n
	}
	check.Bubble(t, "a long backoff", func(t *testing.T) {
		policy := tick.RestartPolicy{MaxPanics: 9, Backoff: tick.Backoff{Min: math.MaxInt64}}
		if n := calls(t, time.Second, policy, func() { time.Sleep(150 * year); panic("p") }); n != 1 {
			t.Fatalf("%d calls, want 1", n)
		}
	})
	check.Bubble(t, "a long interval", func(t *testing.T) {
		if n := calls(t, math.MaxInt64/2+1000, tick.RestartPolicy{}, func() { time.Sleep(150 * year) }); n != 1 {
			t.Fatalf("%d calls, want 1", n)
		}
	})
}

func TestLoopCanceledDuringBackoff(t *testing.T) {
	check.Bubble(t, "does not return the panic that it has reported", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(tick.WithHook(t.Context(), &tick.Hook{Panicked: func(context.Context, *tick.PanicError) {}}), time.Second)
		defer cancel()
		_, err := tick.Run(ctx, 1, func(g *tick.Group) (check.None, error) {
			tick.Loop(g, "l", tick.RestartPolicy{MaxPanics: 5, Backoff: tick.Backoff{Min: time.Hour}}, func(context.Context) error { panic("p") })
			return check.None{}, nil
		})
		check.Nil(t, err)
	})
}

func TestGoexitInPanickedKeepsTheOtherPanics(t *testing.T) {
	check.Bubble(t, "each one is reported", func(t *testing.T) {
		var seen atomic.Int64
		ctx := tick.WithHook(t.Context(), &tick.Hook{Panicked: func(context.Context, *tick.PanicError) {
			seen.Add(1)
			runtime.Goexit()
		}})
		f := func(ctx context.Context, n int) (int, error) {
			if n == 0 {
				return 0, nil
			}
			<-ctx.Done()
			panic(n)
		}
		done := make(chan struct{})
		go func() { // Panicked ends the goroutine of the reader
			defer close(done)
			for _, err := range tick.Stream(ctx, 4, "s", slices.Values([]int{0, 1, 2, 3}), f) {
				check.Nil(t, err)
				synctest.Wait()
				break
			}
		}()
		<-done
		if seen.Load() != 3 {
			t.Fatalf("%d of 3 panics reached the hook", seen.Load())
		}
	})
}

func ExampleLoop() {
	queue := []string{"a", "b"}
	_, err := tick.Run(context.Background(), 1, func(g *tick.Group) (struct{}, error) {
		tick.Loop(g, "writer", tick.RestartPolicy{MaxPanics: 3, Backoff: tick.Backoff{Min: time.Second}}, func(context.Context) error {
			if len(queue) == 0 {
				return tick.ErrStop
			}
			fmt.Println("write", queue[0])
			queue = queue[1:]
			return nil
		})
		return struct{}{}, nil
	})
	fmt.Println(err)
	// Output:
	// write a
	// write b
	// <nil>
}
