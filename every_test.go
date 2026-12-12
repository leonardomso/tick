package tick_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

// everyRun runs f under Every in a group of one, and returns the error of Run.
func everyRun(ctx context.Context, interval time.Duration, policy tick.RestartPolicy, f func(context.Context) error) error {
	_, err := tick.Run(ctx, 1, func(g *tick.Group) (check.None, error) {
		tick.Every(g, "every", interval, policy, f)
		return check.None{}, nil
	})
	return err
}

// everyTimes calls f at the offsets it runs at, and ends after n calls. The
// call i takes took(i).
func everyTimes(t *testing.T, interval time.Duration, n int, took func(i int) time.Duration) []time.Duration {
	t.Helper()
	start := time.Now()
	var at []time.Duration
	err := everyRun(t.Context(), interval, tick.RestartPolicy{}, func(context.Context) error {
		i := len(at)
		at = append(at, time.Since(start))
		time.Sleep(took(i))
		if len(at) == n {
			return tick.ErrStop
		}
		return nil
	})
	check.Nil(t, err)
	// ErrStop ends it at once, without waiting for the next due time.
	check.Elapsed(t, start, at[len(at)-1]+took(len(at)-1))
	return at
}

func everyWant(t *testing.T, got []time.Duration, want ...time.Duration) {
	t.Helper()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("calls at %v, want %v", got, want)
	}
}

func TestEvery(t *testing.T) {
	const s = time.Second

	check.Bubble(t, "the first call is at once and the others are on the interval", func(t *testing.T) {
		everyWant(t, everyTimes(t, 10*s, 4, func(int) time.Duration { return 0 }), 0, 10*s, 20*s, 30*s)
	})

	check.Bubble(t, "the schedule does not drift when calls take time", func(t *testing.T) {
		everyWant(t, everyTimes(t, 10*s, 4, func(int) time.Duration { return 3 * s }), 0, 10*s, 20*s, 30*s)
	})

	check.Bubble(t, "a call that ends at the due time is not skipped", func(t *testing.T) {
		everyWant(t, everyTimes(t, 10*s, 3, func(int) time.Duration { return 10 * s }), 0, 10*s, 20*s)
	})

	check.Bubble(t, "missed times are skipped, and the next call is at the next one ahead", func(t *testing.T) {
		took := func(i int) time.Duration {
			if i == 0 {
				return 25 * s // misses 10s and 20s
			}
			return 0
		}
		everyWant(t, everyTimes(t, 10*s, 3, took), 0, 30*s, 40*s)
	})

	check.Bubble(t, "a call that ends just after a due time waits for the next", func(t *testing.T) {
		took := func(i int) time.Duration {
			if i == 0 {
				return 10*s + 1
			}
			return 0
		}
		everyWant(t, everyTimes(t, 10*s, 2, took), 0, 20*s)
	})

	check.Bubble(t, "calls never overlap", func(t *testing.T) {
		var running, most atomic.Int32
		calls := 0
		check.Nil(t, everyRun(t.Context(), time.Second, tick.RestartPolicy{}, func(context.Context) error {
			most.Store(max(most.Load(), running.Add(1)))
			time.Sleep(5 * time.Second)
			running.Add(-1)
			if calls++; calls == 4 {
				return tick.ErrStop
			}
			return nil
		}))
		if most.Load() != 1 {
			t.Fatalf("%d calls at once", most.Load())
		}
	})

	check.Bubble(t, "after a panic the next call is at the first due time after the backoff", func(t *testing.T) {
		var r check.Reports
		start := time.Now()
		var at []time.Duration
		// The backoff is between 20s and 40s, so the call is at 20s, 30s or 40s.
		policy := tick.RestartPolicy{MaxPanics: 1, Backoff: tick.Backoff{Min: 40 * s, Max: 40 * s}}
		err := everyRun(tick.WithHook(t.Context(), r.Hook()), 10*s, policy, func(context.Context) error {
			at = append(at, time.Since(start))
			if len(at) == 1 {
				panic("p")
			}
			return tick.ErrStop
		})
		check.Nil(t, err)
		if len(at) != 2 || at[1] < 20*s || at[1] > 40*s || at[1]%(10*s) != 0 {
			t.Fatalf("calls at %v, want the second on a due time between 20s and 40s", at)
		}
		if r.Count() != 1 {
			t.Fatalf("%d reports", r.Count())
		}
	})

	check.Bubble(t, "a panic without a backoff keeps the schedule", func(t *testing.T) {
		start := time.Now()
		var at []time.Duration
		err := everyRun(t.Context(), 10*s, tick.RestartPolicy{MaxPanics: 1}, func(context.Context) error {
			at = append(at, time.Since(start))
			if len(at) == 1 {
				panic("p")
			}
			return tick.ErrStop
		})
		check.Nil(t, err)
		everyWant(t, at, 0, 10*s)
	})

	check.Bubble(t, "ErrStop ends it without an error, also when wrapped", func(t *testing.T) {
		calls := 0
		check.Nil(t, everyRun(t.Context(), time.Second, tick.RestartPolicy{}, func(context.Context) error {
			if calls++; calls == 3 {
				return fmt.Errorf("enough: %w", tick.ErrStop)
			}
			return nil
		}))
		if calls != 3 {
			t.Fatalf("called %d times", calls)
		}
	})

	check.Bubble(t, "a cancel is a normal end, also while it waits", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
		defer cancel()
		start := time.Now()
		calls := 0
		check.Nil(t, everyRun(ctx, 10*s, tick.RestartPolicy{}, func(context.Context) error { calls++; return nil }))
		if calls != 4 {
			t.Fatalf("called %d times", calls)
		}
		check.Elapsed(t, start, 35*s)
	})

	check.Bubble(t, "a cancel during a call is a normal end", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		check.Nil(t, everyRun(ctx, 10*s, tick.RestartPolicy{}, func(ctx context.Context) error {
			time.Sleep(10 * s)
			<-ctx.Done()
			return ctx.Err()
		}))
	})

	check.Bubble(t, "an error fails the group at once", func(t *testing.T) {
		calls := 0
		err := everyRun(t.Context(), time.Second, tick.RestartPolicy{MaxPanics: 9}, func(context.Context) error { calls++; return check.ErrBoom })
		if err != check.ErrBoom || calls != 1 {
			t.Fatalf("got %v after %d calls", err, calls)
		}
	})

	check.Bubble(t, "gives up after too many panics, and reports the others", func(t *testing.T) {
		var r check.Reports
		calls := 0
		err := everyRun(tick.WithHook(t.Context(), r.Hook()), s, tick.RestartPolicy{MaxPanics: 2}, func(context.Context) error { calls++; panic("p") })
		check.PanicError(t, err, "every", "p")
		if calls != 3 || r.Count() != 2 {
			t.Fatalf("%d calls, %d reports", calls, r.Count())
		}
	})

	check.Bubble(t, "forgets old panics after ResetAfter", func(t *testing.T) {
		var r check.Reports
		calls := 0
		policy := tick.RestartPolicy{MaxPanics: 1, ResetAfter: time.Minute}
		err := everyRun(tick.WithHook(t.Context(), r.Hook()), 2*time.Minute, policy, func(context.Context) error {
			if calls++; calls > 5 {
				return tick.ErrStop
			}
			panic("p")
		})
		check.Nil(t, err)
		if r.Count() != 5 {
			t.Fatalf("%d reports", r.Count())
		}
	})

	t.Run("logs a panic without a hook", func(t *testing.T) {
		l := check.CaptureLogs(t)
		synctest.Test(t, func(t *testing.T) {
			calls := 0
			check.Nil(t, everyRun(t.Context(), time.Second, tick.RestartPolicy{MaxPanics: 1}, func(context.Context) error {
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

	check.Bubble(t, "the hook sees each call as a task", func(t *testing.T) {
		var starts, ends atomic.Int32
		hook := &tick.Hook{
			TaskStart: func(ctx context.Context, _ tick.TaskInfo) context.Context { starts.Add(1); return ctx },
			TaskEnd:   func(context.Context, tick.TaskInfo, error) { ends.Add(1) },
		}
		calls := 0
		check.Nil(t, everyRun(tick.WithHook(t.Context(), hook), time.Second, tick.RestartPolicy{}, func(context.Context) error {
			if calls++; calls == 3 {
				return tick.ErrStop
			}
			return nil
		}))
		if starts.Load() != 3 || ends.Load() != 3 {
			t.Fatalf("%d starts, %d ends", starts.Load(), ends.Load())
		}
	})

	check.Bubble(t, "Goexit is a failure", func(t *testing.T) {
		check.Is(t, everyRun(t.Context(), time.Second, tick.RestartPolicy{}, func(context.Context) error { runtime.Goexit(); return nil }), tick.ErrGoexit)
	})

	check.Bubble(t, "uses one timer for the whole run", func(t *testing.T) {
		const ticks = 2000
		calls := 0
		f := func(context.Context) error {
			if calls++; calls == ticks {
				return tick.ErrStop
			}
			return nil
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		check.Nil(t, everyRun(t.Context(), time.Millisecond, tick.RestartPolicy{}, f))
		runtime.ReadMemStats(&after)
		// A timer for each tick would allocate at least 2000 objects.
		if n := after.Mallocs - before.Mallocs; n > ticks/4 {
			t.Fatalf("%d allocations for %d ticks", n, ticks)
		}
	})
}

// Every panics in the function passed to Run, which returns that as a
// PanicError.
func TestEveryMisuse(t *testing.T) {
	for name, tc := range map[string]struct {
		interval time.Duration
		policy   tick.RestartPolicy
	}{
		"zero interval":     {0, tick.RestartPolicy{}},
		"negative interval": {-time.Second, tick.RestartPolicy{}},
		"negative panics":   {time.Second, tick.RestartPolicy{MaxPanics: -1}},
	} {
		t.Run(name, func(t *testing.T) {
			err := everyRun(t.Context(), tc.interval, tc.policy, nil)
			p, ok := errors.AsType[*tick.PanicError](err)
			if !ok {
				t.Fatalf("got %v, want a panic", err)
			}
			if msg, _ := p.Value.(string); !strings.HasPrefix(msg, "tick: ") {
				t.Fatalf("got panic %v, want a message of tick", p.Value)
			}
		})
	}
}

func TestEveryRace(t *testing.T) {
	check.Bubble(t, "mixes success, failure, panic, Goexit and cancel", func(t *testing.T) {
		var wg sync.WaitGroup
		var results [5]error
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		var r check.Reports
		ctx = tick.WithHook(ctx, r.Hook())
		bodies := []func(context.Context) error{
			func(context.Context) error { return nil },
			func(context.Context) error { return check.ErrBoom },
			func(context.Context) error { panic("p") },
			func(context.Context) error { runtime.Goexit(); return nil },
			func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() },
		}
		for i, f := range bodies {
			wg.Go(func() {
				results[i] = everyRun(ctx, 7*time.Second, tick.RestartPolicy{MaxPanics: 3, Backoff: tick.Backoff{Min: time.Second}}, f)
			})
		}
		wg.Wait()
		check.Nil(t, results[0])
		check.Is(t, results[1], check.ErrBoom)
		check.PanicError(t, results[2], "every", "p")
		check.Is(t, results[3], tick.ErrGoexit)
		check.Nil(t, results[4])
		if r.Count() != 3 {
			t.Fatalf("%d reports", r.Count())
		}
	})
}

func ExampleEvery() {
	n := 0
	_, err := tick.Run(context.Background(), 1, func(g *tick.Group) (struct{}, error) {
		tick.Every(g, "heartbeat", 10*time.Millisecond, tick.RestartPolicy{}, func(context.Context) error {
			n++
			fmt.Println("beat", n)
			if n == 3 {
				return tick.ErrStop
			}
			return nil
		})
		return struct{}{}, nil
	})
	fmt.Println(err)
	// Output:
	// beat 1
	// beat 2
	// beat 3
	// <nil>
}
