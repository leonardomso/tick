package combine_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/batch"
	"github.com/leonardomso/tick/guard"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/pool"
	"github.com/leonardomso/tick/share"
)

// These are bugs and questions that users of conc reported. The number is that of
// the issue in github.com/sourcegraph/conc.
func TestIssuesOfConc(t *testing.T) {
	check.Bubble(t, "#112: without a limit, each task starts, also if the others wait for it", func(t *testing.T) {
		const n = 500
		var all sync.WaitGroup
		meet := func(context.Context) (check.None, error) { all.Done(); all.Wait(); return check.None{}, nil }
		all.Add(n)
		_, err := tick.Run(t.Context(), tick.NoLimit, func(_ context.Context, g *tick.Group) (check.None, error) {
			for range n {
				g.Go("meet", meet)
			}
			return check.None{}, nil
		})
		check.Nil(t, err)
		all.Add(n)
		check.Nil(t, tick.ForEachIndex(t.Context(), tick.NoLimit, "meet", n, func(ctx context.Context, _ int) error {
			_, err := meet(ctx)
			return err
		}))
	})

	check.Bubble(t, "#143: the joined errors are one flat list", func(t *testing.T) {
		const n = 50
		fail := func(context.Context) (int, error) { return 0, errors.New("e") }
		flat := func(name string, err error) {
			if list, ok := err.(interface{ Unwrap() []error }); !ok || len(list.Unwrap()) != n {
				t.Errorf("%s: %T is not a list of %d errors", name, err, n)
			}
		}
		_, err := tick.RunAll(t.Context(), 4, func(_ context.Context, g *tick.Group) (check.None, error) {
			for range n {
				g.Go("t", fail)
			}
			return check.None{}, nil
		})
		flat("RunAll", err)
		_, err = tick.MapAll(t.Context(), 4, "t", make([]int, n), func(ctx context.Context, _ int) (int, error) { return fail(ctx) })
		flat("MapAll", err)
		_, err = tick.CollectAll(t.Context(), 4, func(_ context.Context, c *tick.Collector[int]) error {
			for range n {
				c.Go("t", fail)
			}
			return nil
		})
		flat("CollectAll", err)
	})

	check.Bubble(t, "#156: the results after the last error stay", func(t *testing.T) {
		results, err := tick.CollectAll(t.Context(), 1, func(_ context.Context, c *tick.Collector[int]) error {
			for i := range 4 {
				c.Go("t", func(context.Context) (int, error) {
					if i == 1 {
						return 0, errors.New("e")
					}
					return i, nil
				})
			}
			return nil
		})
		if len(results) != 4 || results[1].Err == nil || results[2].Value != 2 || results[3].Value != 3 || err == nil {
			t.Errorf("got %v, %v", results, err)
		}
	})

	check.Bubble(t, "#133: a task starts a task after the body has returned", func(t *testing.T) {
		got, err := tick.Collect(t.Context(), 2, func(_ context.Context, c *tick.Collector[string]) error {
			c.Go("a", func(context.Context) (string, error) {
				time.Sleep(time.Second)
				c.Go("b", func(context.Context) (string, error) { return "b", nil })
				return "a", nil
			})
			return nil
		})
		check.Nil(t, err)
		if strings.Join(got, "") != "ab" {
			t.Errorf("got %v", got)
		}
	})

	check.Bubble(t, "#103: a caller that waits for a place gets an error when the pool stops", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 0})
		slow := func(context.Context) (int, error) { time.Sleep(time.Minute); return 0, nil }
		running := p.Go(t.Context(), slow)
		refused := make(chan error, 1)
		go func() {
			_, err := p.Go(t.Context(), slow).Wait()
			refused <- err
		}()
		time.Sleep(time.Second)
		check.Nil(t, p.Shutdown(t.Context()))
		_, err := running.Wait()
		check.Nil(t, err)
		err = <-refused
		check.Is(t, err, pool.ErrClosed)
		check.Is(t, err, tick.ErrNotStarted)
	})

	check.Bubble(t, "#136: a map is the input of a stream", func(t *testing.T) {
		sizes := map[string]int{"a": 1, "b": 2}
		sum := 0
		for n, err := range tick.StreamUnordered(t.Context(), 2, "t", maps.Keys(sizes), func(_ context.Context, k string) (int, error) {
			return sizes[k], nil
		}) {
			check.Nil(t, err)
			sum += n
		}
		if sum != 3 {
			t.Errorf("got %d, want 3", sum)
		}
	})
}

// A side task, such as a heartbeat, runs while the main task works. Issue #141 of conc.
func TestSideTask(t *testing.T) {
	boom := errors.New("boom")
	run := func(t *testing.T, beat, work error) (string, error, time.Duration) { //nolint:staticcheck // the error belongs to the string
		t.Helper()
		start := time.Now()
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		got, err := tick.Run(ctx, 2, func(_ context.Context, g *tick.Group) (string, error) {
			tick.Every(g, "heartbeat", time.Second, tick.RestartPolicy{}, func(context.Context) error {
				if time.Since(start) >= 2*time.Second {
					return beat
				}
				return nil
			})
			got, err := g.Go("work", func(ctx context.Context) (string, error) {
				select {
				case <-time.After(4500 * time.Millisecond):
					return "done", work
				case <-ctx.Done():
					return "", ctx.Err()
				}
			}).Wait()
			if err != nil {
				return "", err
			}
			stop()
			return got, nil
		})
		return got, err, time.Since(start)
	}
	check.Bubble(t, "ends with the main task, without an error", func(t *testing.T) {
		got, err, took := run(t, nil, nil)
		check.Nil(t, err)
		if got != "done" || took != 4500*time.Millisecond {
			t.Errorf("got %q after %v", got, took)
		}
	})
	check.Bubble(t, "ends when the main task fails", func(t *testing.T) {
		_, err, _ := run(t, nil, boom)
		check.Is(t, err, boom)
		check.NotIs(t, err, context.Canceled)
	})
	check.Bubble(t, "stops the main task when it fails itself", func(t *testing.T) {
		_, err, took := run(t, boom, nil)
		check.Is(t, err, boom)
		if took != 2*time.Second {
			t.Errorf("ended after %v", took)
		}
	})
}

// Several groups share the workers of one pool. Issue #84 of conc.
func TestOneLimitForSeveralGroups(t *testing.T) {
	check.Bubble(t, "is the number of workers", func(t *testing.T) {
		shared := pool.New("requests", pool.Policy{Workers: 3, Queue: 0})
		defer check.Shutdown(t, shared)
		var running, most atomic.Int32
		load := func(context.Context) (string, error) {
			now := running.Add(1)
			defer running.Add(-1)
			for m := most.Load(); now > m && !most.CompareAndSwap(m, now); m = most.Load() {
			}
			time.Sleep(time.Second)
			return "ok", nil
		}
		start := time.Now()
		_, err := tick.Map(t.Context(), tick.NoLimit, "query", make([]int, 4), func(ctx context.Context, _ int) ([]string, error) {
			return tick.Map(ctx, tick.NoLimit, "page", make([]int, 3), func(ctx context.Context, _ int) (string, error) {
				return shared.Go(ctx, load).Wait()
			})
		})
		check.Nil(t, err)
		if most.Load() != 3 || time.Since(start) != 4*time.Second {
			t.Errorf("%d at the same time, %v in total", most.Load(), time.Since(start))
		}
	})
}

// A nil function is found where the program creates the part, and not at the first call.
func TestNilFunctionWhenCreated(t *testing.T) {
	limiter := guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: time.Second, Burst: 1})
	breaker := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: time.Second})
	for name, create := range map[string]func(){
		"batch.New":              func() { batch.New[int, int]("b", nil, batch.Policy{MaxSize: 1, Limit: 1}) },
		"share.New":              func() { share.New[int, int]("s", nil) },
		"guard.Timeout":          func() { guard.Timeout[int](time.Second, nil) },
		"guard.Retry":            func() { guard.Retry[int](guard.RetryPolicy{Attempts: 1}, nil) },
		"guard.Hedge":            func() { guard.Hedge[int](time.Second, 2, nil) },
		"guard.Breaker.Wrap":     func() { breaker.Wrap[int](nil) },
		"guard.RateLimiter.Wrap": func() { limiter.Wrap[int](nil) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if got, want := fmt.Sprint(recover()), "tick: the function of "+name+" must not be nil"; got != want {
					t.Errorf("got the panic %q, want %q", got, want)
				}
			}()
			create()
		})
	}
}
