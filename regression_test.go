package tick_test

import (
	"context"
	"iter"
	"math"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
)

func TestShareLastCallerDeadline(t *testing.T) {
	bubble(t, "matches the deadline, not a cancel", func(t *testing.T) {
		s := tick.NewShare("s", func(ctx context.Context, _ int) (int, error) { return untilCanceled(ctx) })
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := s.Do(ctx, 1)
		wantIs(t, err, context.DeadlineExceeded)
		if strings.Contains(err.Error(), "still running") {
			t.Fatalf("the call has ended, but the error says %q", err)
		}
	})
}

// A context that was canceled by a panic has that panic as its cause. Work that
// stops because of it did not panic itself.
func TestPanicAsCause(t *testing.T) {
	stop := func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, context.Cause(ctx) }

	bubble(t, "is not reported again by a pool", func(t *testing.T) {
		var r reports
		p := tick.NewPool("p", 1, 1)
		defer shutdown(t, p)
		_, err := tick.Run(tick.WithHook(t.Context(), r.hook()), 1, func(g *tick.Group) (none, error) {
			g.Go("outer", func(ctx context.Context) (none, error) {
				p.Go(ctx, stop)
				synctest.Wait()
				panic("p")
			})
			return none{}, nil
		})
		wantPanicError(t, err, "outer", "p")
		synctest.Wait()
		if r.count() != 0 {
			t.Fatalf("reported %d times, but Run returned it", r.count())
		}
	})

	bubble(t, "is a cancel for a nested group", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 2, func(g *tick.Group) (none, error) {
			g.Go("outer", func(ctx context.Context) (none, error) {
				_, err := tick.RunAll(ctx, 2, func(g *tick.Group) (none, error) {
					g.Go("a", stop)
					g.Go("b", stop)
					return none{}, nil
				})
				if n := strings.Count(err.Error(), "panicked"); n != 1 {
					t.Errorf("the nested group returned the cause %d times: %q", n, err)
				}
				wantIs(t, err, context.Canceled)
				return none{}, err
			})
			synctest.Wait()
			g.Go("bad", panicking("p"))
			return none{}, nil
		})
		if strings.Count(err.Error(), "panicked") != 1 {
			t.Fatalf("got %q", err)
		}
	})
}

func TestNewPanicBesideItsCause(t *testing.T) {
	bubble(t, "is not lost", func(t *testing.T) {
		_, err := tick.Run(t.Context(), 2, func(g *tick.Group) (none, error) {
			g.Go("outer", func(ctx context.Context) (none, error) {
				return tick.Run(ctx, 1, func(g *tick.Group) (none, error) {
					g.Cleanup("close", func(context.Context) error { panic("second") })
					return g.Go("wait", func(ctx context.Context) (none, error) {
						<-ctx.Done()
						return none{}, context.Cause(ctx)
					}).Wait()
				})
			})
			synctest.Wait()
			g.Go("bad", panicking("first"))
			return none{}, nil
		})
		for _, want := range []string{"first", "second"} {
			if !strings.Contains(err.Error(), "panicked: "+want) {
				t.Errorf("the panic %q is missing in %q", want, err)
			}
		}
	})
}

func TestHedgeGoexitWithPanic(t *testing.T) {
	bubble(t, "reports the panic of the other copy", func(t *testing.T) {
		var r reports
		var calls atomic.Int64
		_, err := tick.Run(tick.WithHook(t.Context(), r.hook()), 1, func(g *tick.Group) (int, error) {
			return g.Go("h", tick.Hedge(time.Second, 2, func(ctx context.Context) (int, error) {
				if calls.Add(1) == 2 {
					panic("p")
				}
				<-ctx.Done()
				runtime.Goexit()
				return 0, nil
			})).Wait()
		})
		wantIs(t, err, tick.ErrGoexit)
		if r.count() != 1 {
			t.Fatalf("%d reports", r.count())
		}
	})
}

func TestCleanupGoexitEndsContext(t *testing.T) {
	bubble(t, "ends", func(t *testing.T) {
		parent, cancel := context.WithCancel(t.Context())
		defer cancel()
		var ctx context.Context
		go func() {
			_, _ = tick.Run(parent, 1, func(g *tick.Group) (none, error) {
				g.Cleanup("exit", func(context.Context) error { runtime.Goexit(); return nil })
				return g.Go("keep", func(c context.Context) (none, error) { ctx = c; return none{}, nil }).Wait()
			})
		}()
		synctest.Wait()
		wantIs(t, ctx.Err(), context.Canceled)
	})
}

// A hook that panics in TaskEnd, after a task that panicked, makes two panics.
func TestPanicInTaskAndTaskEnd(t *testing.T) {
	setup := func(t *testing.T) (context.Context, *reports) {
		r := &reports{}
		hook := r.hook()
		hook.TaskEnd = func(_ context.Context, _ tick.TaskInfo, err error) {
			if err != nil {
				panic("end")
			}
		}
		return tick.WithHook(t.Context(), hook), r
	}
	bubble(t, "both are reported by a pool", func(t *testing.T) {
		ctx, r := setup(t)
		p := tick.NewPool("p", 1, 1)
		p.Go(ctx, panicking("p"))
		shutdown(t, p)
		if r.count() != 2 {
			t.Fatalf("%d reports, want 2", r.count())
		}
	})
	bubble(t, "both are returned by a group", func(t *testing.T) {
		ctx, r := setup(t)
		_, err := tick.Map(ctx, 1, "m", []int{1}, func(context.Context, int) (int, error) { panic("p") })
		wantPanicError(t, err, "m[0]", "p")
		if strings.Count(err.Error(), "panicked") != 2 || r.count() != 0 {
			t.Fatalf("got %q and %d reports", err, r.count())
		}
	})
	bubble(t, "TaskEnd alone names the item", func(t *testing.T) {
		ctx, _ := setup(t)
		_, err := tick.Map(ctx, 1, "m", []int{1}, func(context.Context, int) (int, error) { return 0, errBoom })
		wantPanicError(t, err, "m[0]", "end")
	})
}

// twoPanics returns an error with two panics in it, as a nested group does.
func twoPanics(ctx context.Context) (int, error) {
	return tick.Run(ctx, 1, func(g *tick.Group) (int, error) {
		g.Cleanup("close", func(context.Context) error { panic("second") })
		panic("first")
	})
}

func TestTwoPanicsInOneError(t *testing.T) {
	bubble(t, "are both reported by a pool", func(t *testing.T) {
		var r reports
		p := tick.NewPool("p", 1, 1)
		p.Go(tick.WithHook(t.Context(), r.hook()), twoPanics)
		shutdown(t, p)
		if r.count() != 2 {
			t.Fatalf("%d reports, want 2", r.count())
		}
	})
	bubble(t, "are both yielded or reported by a stream", func(t *testing.T) {
		items := func(yield func(int) bool) { _ = yield(0) && yield(1) }
		f := func(ctx context.Context, n int) (int, error) {
			if n == 0 {
				return 0, nil
			}
			return twoPanics(ctx)
		}
		for _, leave := range []bool{true, false} {
			var r reports
			seen := 0
			for _, err := range tick.Stream(tick.WithHook(t.Context(), r.hook()), 2, "s", iter.Seq[int](items), f) {
				synctest.Wait()
				if err != nil {
					seen = strings.Count(err.Error(), "panicked")
				} else if leave {
					break
				}
			}
			if seen+r.count() != 2 {
				t.Fatalf("leave %v: %d yielded, %d reported, want 2 in all", leave, seen, r.count())
			}
		}
	})
}

func TestStreamStartsNothingAfterFailure(t *testing.T) {
	bubble(t, "even if items was waiting", func(t *testing.T) {
		var calls atomic.Int64
		items := func(yield func(int) bool) {
			if yield(0) {
				time.Sleep(time.Second) // item 0 fails meanwhile
				yield(1)
			}
		}
		slow := func(_ context.Context, _ int) (int, error) { calls.Add(1); return 0, errBoom }
		for _, err := range tick.Stream(t.Context(), 3, "s", iter.Seq[int](items), slow) {
			wantIs(t, err, errBoom)
			time.Sleep(time.Minute) // keep the stream open
		}
		if calls.Load() != 1 {
			t.Fatalf("%d calls, want 1", calls.Load())
		}
	})
}

func TestEveryExtremeDurations(t *testing.T) {
	const year = 365 * 24 * time.Hour
	calls := func(t *testing.T, interval time.Duration, policy tick.RestartPolicy, f func()) int {
		n := 0
		var r reports
		ctx, cancel := context.WithTimeout(tick.WithHook(t.Context(), r.hook()), 200*year)
		defer cancel()
		_, _ = tick.Run(ctx, 1, func(g *tick.Group) (none, error) {
			tick.Every(g, "e", interval, policy, func(context.Context) error {
				if n++; n > 5 {
					return tick.ErrStop
				}
				f()
				return nil
			})
			return none{}, nil
		})
		return n
	}
	bubble(t, "a long backoff", func(t *testing.T) {
		policy := tick.RestartPolicy{MaxPanics: 9, Backoff: tick.Backoff{Min: math.MaxInt64}}
		if n := calls(t, time.Second, policy, func() { time.Sleep(150 * year); panic("p") }); n != 1 {
			t.Fatalf("%d calls, want 1", n)
		}
	})
	bubble(t, "a long interval", func(t *testing.T) {
		if n := calls(t, math.MaxInt64/2+1000, tick.RestartPolicy{}, func() { time.Sleep(150 * year) }); n != 1 {
			t.Fatalf("%d calls, want 1", n)
		}
	})
}

func TestBreakerIgnoresWorkThatNeverRan(t *testing.T) {
	bubble(t, "such as a refusal of a rate limiter", func(t *testing.T) {
		limiter := tick.NewRateLimiter(1, time.Hour, 1)
		breaker := tick.NewBreaker(tick.BreakerPolicy{Failures: 1, Cooldown: time.Hour})
		call := breaker.Wrap(tick.Timeout(time.Second, limiter.Wrap(value(1))))
		_, err := call(t.Context())
		wantNil(t, err)
		for range 3 {
			_, err = call(t.Context())
			wantIs(t, err, tick.ErrNotStarted)
			wantNotIs(t, err, tick.ErrBreakerOpen)
		}
	})
}
