package guard_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/guard"
	"github.com/leonardomso/tick/internal/check"
)

func wantState(t *testing.T, b *guard.Breaker, want guard.BreakerState) {
	t.Helper()
	if got := b.State(); got != want {
		t.Fatalf("the breaker is %v, want %v", got, want)
	}
}

// changeLog keeps the changes that OnChange gets.
type changeLog struct {
	mu   sync.Mutex
	list []string
}

func (l *changeLog) add(from, to guard.BreakerState) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.list = append(l.list, fmt.Sprintf("%v>%v", from, to))
}

func (l *changeLog) want(t *testing.T, want string) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	if got := strings.Join(l.list, " "); got != want {
		t.Fatalf("got the changes %q, want %q", got, want)
	}
}

func TestBreakerState(t *testing.T) {
	check.Bubble(t, "follows the calls, and OnChange sees each change once", func(t *testing.T) {
		var log changeLog
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 2, Cooldown: breakerCooldown, OnChange: log.add})
		bad, good := b.Wrap(check.Failure(check.ErrBoom)), b.Wrap(check.Value(1))
		wantState(t, b, guard.BreakerClosed)
		breakerTrip(t, bad, 1)
		wantState(t, b, guard.BreakerClosed)
		breakerTrip(t, bad, 1)
		wantState(t, b, guard.BreakerOpen)
		breakerWantOpen(t, good)
		time.Sleep(breakerCooldown)
		wantState(t, b, guard.BreakerOpen) // until a call comes
		breakerTrip(t, bad, 1)
		wantState(t, b, guard.BreakerOpen)
		time.Sleep(breakerCooldown)
		_, err := b.Wrap(func(context.Context) (int, error) { wantState(t, b, guard.BreakerTrial); return 1, nil })(t.Context())
		check.Nil(t, err)
		wantState(t, b, guard.BreakerClosed)
		log.want(t, "closed>open open>trial trial>open open>trial trial>closed")
	})
	t.Run("has a name", func(t *testing.T) {
		names := fmt.Sprint(guard.BreakerClosed, guard.BreakerOpen, guard.BreakerTrial, guard.BreakerState(9))
		if names != "closed open trial BreakerState(9)" {
			t.Fatalf("got %q", names)
		}
	})
}

func TestBreakerSuccesses(t *testing.T) {
	open := func(t *testing.T, successes int) *guard.Breaker {
		t.Helper()
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 2, Cooldown: breakerCooldown, Successes: successes})
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 2)
		time.Sleep(breakerCooldown)
		return b
	}
	good := func(t *testing.T, b *guard.Breaker) {
		t.Helper()
		_, err := b.Wrap(check.Value(1))(t.Context())
		check.Nil(t, err)
	}
	check.Bubble(t, "closes after that many trials, without a cooldown between them", func(t *testing.T) {
		b := open(t, 3)
		good(t, b)
		wantState(t, b, guard.BreakerTrial)
		good(t, b)
		wantState(t, b, guard.BreakerTrial)
		good(t, b)
		wantState(t, b, guard.BreakerClosed)
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1)
		wantState(t, b, guard.BreakerClosed) // the failures start again from 0
	})
	check.Bubble(t, "0 and 1 mean one trial", func(t *testing.T) {
		for _, successes := range []int{0, 1} {
			b := open(t, successes)
			good(t, b)
			wantState(t, b, guard.BreakerClosed)
		}
	})
	check.Bubble(t, "a failure opens it, and the count starts again", func(t *testing.T) {
		b := open(t, 2)
		good(t, b)
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 1)
		wantState(t, b, guard.BreakerOpen)
		breakerWantOpen(t, b.Wrap(check.Value(1)))
		time.Sleep(breakerCooldown)
		good(t, b)
		wantState(t, b, guard.BreakerTrial)
		good(t, b)
		wantState(t, b, guard.BreakerClosed)
	})
	check.Bubble(t, "a trial that says nothing changes nothing", func(t *testing.T) {
		b := open(t, 2)
		good(t, b)
		_, err := b.Wrap(check.Failure(tick.ErrNotStarted))(t.Context())
		check.Is(t, err, tick.ErrNotStarted)
		wantState(t, b, guard.BreakerTrial)
		good(t, b)
		wantState(t, b, guard.BreakerClosed)
	})
	check.Bubble(t, "one trial at a time", func(t *testing.T) {
		b := open(t, 2)
		good(t, b)
		release, done := make(chan struct{}), make(chan error)
		go func() {
			_, err := b.Wrap(func(context.Context) (int, error) { <-release; return 1, nil })(context.Background())
			done <- err
		}()
		synctest.Wait()
		time.Sleep(10 * breakerCooldown) // a trial of Wrap always ends, so nobody takes its place
		breakerWantOpen(t, b.Wrap(check.Value(1)))
		close(release)
		check.Nil(t, <-done)
		wantState(t, b, guard.BreakerClosed)
	})
	check.Panics(t, func() { guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: time.Second, Successes: -1}) })
}

func TestBreakerAllow(t *testing.T) {
	policy := guard.BreakerPolicy{Failures: 2, Cooldown: breakerCooldown}
	record := func(t *testing.T, b *guard.Breaker, err error) {
		t.Helper()
		call, refused := b.Allow(t.Context())
		check.Nil(t, refused)
		call.Record(err)
	}
	refused := func(t *testing.T, b *guard.Breaker) {
		t.Helper()
		call, err := b.Allow(t.Context())
		check.Is(t, err, guard.ErrBreakerOpen)
		check.Is(t, err, tick.ErrNotStarted)
		if call != nil {
			t.Fatal("got a call")
		}
	}
	check.Bubble(t, "counts as Wrap does", func(t *testing.T) {
		b := guard.NewBreaker(policy)
		record(t, b, check.ErrBoom)
		record(t, b, nil)
		record(t, b, check.ErrBoom)
		record(t, b, tick.ErrNotStarted) // says nothing
		wantState(t, b, guard.BreakerClosed)
		record(t, b, check.ErrBoom)
		refused(t, b)
		breakerWantOpen(t, b.Wrap(check.Value(1)))
		time.Sleep(breakerCooldown)
		record(t, b, nil)
		wantState(t, b, guard.BreakerClosed)
	})
	check.Bubble(t, "the end of its context is no failure", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown})
		ctx, cancel := context.WithCancel(t.Context())
		call, err := b.Allow(ctx)
		check.Nil(t, err)
		cancel()
		call.Record(ctx.Err())
		wantState(t, b, guard.BreakerClosed)
		record(t, b, context.Canceled) // that of somebody else
		wantState(t, b, guard.BreakerOpen)
	})
	check.Bubble(t, "only the first Record counts", func(t *testing.T) {
		b := guard.NewBreaker(policy)
		call, err := b.Allow(t.Context())
		check.Nil(t, err)
		for range 5 {
			call.Record(check.ErrBoom)
		}
		wantState(t, b, guard.BreakerClosed)
	})
	check.Bubble(t, "a trial without a Record makes place after the cooldown", func(t *testing.T) {
		b := guard.NewBreaker(policy)
		breakerTrip(t, b.Wrap(check.Failure(check.ErrBoom)), 2)
		time.Sleep(breakerCooldown)
		lost, err := b.Allow(t.Context())
		check.Nil(t, err)
		time.Sleep(breakerCooldown - time.Nanosecond)
		refused(t, b)
		time.Sleep(time.Nanosecond)
		next, err := b.Allow(t.Context())
		check.Nil(t, err)
		lost.Record(check.ErrBoom) // too late
		wantState(t, b, guard.BreakerTrial)
		refused(t, b)
		next.Record(nil)
		wantState(t, b, guard.BreakerClosed)
	})
	check.Bubble(t, "a panic in FailIf counts as a failure", func(t *testing.T) {
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown, FailIf: func(error) bool { panic("in FailIf") }})
		call, err := b.Allow(t.Context())
		check.Nil(t, err)
		check.Panics(t, func() { call.Record(check.ErrBoom) })
		wantState(t, b, guard.BreakerOpen)
	})
}

func TestBreakerOnChange(t *testing.T) {
	bad := check.Failure(check.ErrBoom)
	check.Bubble(t, "a panic in it is reported, and changes nothing", func(t *testing.T) {
		var reports check.Reports
		ctx := tick.WithHook(t.Context(), reports.Hook())
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown, OnChange: func(_, _ guard.BreakerState) { panic("oops") }})
		_, err := b.Wrap(bad)(ctx)
		if err != check.ErrBoom {
			t.Fatalf("got %v", err)
		}
		wantState(t, b, guard.BreakerOpen)
		if p := reports.Panics(); len(p) != 1 || p[0].Value != "oops" || p[0].Task != "BreakerPolicy.OnChange" {
			t.Fatalf("got the reports %v", p)
		}
	})
	check.Bubble(t, "it runs also while the work panics", func(t *testing.T) {
		var log changeLog
		b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown, OnChange: log.add})
		check.Panics(t, func() { _, _ = b.Wrap(check.Panicking("kaput"))(t.Context()) })
		log.want(t, "closed>open")
	})
	check.Bubble(t, "it can use the breaker, and the changes stay in order", func(t *testing.T) {
		var log changeLog
		var b *guard.Breaker
		b = guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown, OnChange: func(from, to guard.BreakerState) {
			if to == guard.BreakerOpen && len(log.list) == 0 {
				time.Sleep(breakerCooldown)
				_, err := b.Wrap(check.Value(1))(context.Background()) // two more changes
				check.Nil(t, err)
			}
			log.add(from, to)
		}})
		breakerTrip(t, b.Wrap(bad), 1)
		log.want(t, "closed>open open>trial trial>closed")
	})
	check.Bubble(t, "a Goexit in it loses no change", func(t *testing.T) {
		var log changeLog
		var b *guard.Breaker
		first := true
		b = guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: breakerCooldown, OnChange: func(from, to guard.BreakerState) {
			log.add(from, to)
			if first {
				first = false
				time.Sleep(breakerCooldown)
				_, _ = b.Wrap(check.Value(1))(context.Background())
				runtime.Goexit()
			}
		}})
		go func() { _, _ = b.Wrap(bad)(context.Background()) }()
		time.Sleep(2 * breakerCooldown)
		synctest.Wait()
		log.want(t, "closed>open open>trial trial>closed")
		breakerTrip(t, b.Wrap(bad), 1)
		log.want(t, "closed>open open>trial trial>closed closed>open")
	})
	t.Run("one at a time and in order, with many callers", func(t *testing.T) {
		for range 50 {
			var inside atomic.Int64
			var changes [][2]guard.BreakerState
			b := guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: time.Microsecond, Successes: 2, OnChange: func(from, to guard.BreakerState) {
				if inside.Add(1) != 1 {
					t.Error("two calls at a time")
				}
				changes = append(changes, [2]guard.BreakerState{from, to})
				runtime.Gosched()
				inside.Add(-1)
			}})
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					for range 50 {
						err := []error{nil, check.ErrBoom, tick.ErrNotStarted}[rand.IntN(3)]
						if call, refused := b.Allow(t.Context()); refused == nil && rand.IntN(5) > 0 {
							call.Record(err)
						}
						_, _ = b.Wrap(func(context.Context) (int, error) { return 0, err })(t.Context())
					}
				})
			}
			wg.Wait()
			now := guard.BreakerClosed
			for _, c := range changes {
				if c[0] != now || c[0] == c[1] {
					t.Fatalf("the change %v came in the state %v", c, now)
				}
				now = c[1]
			}
			wantState(t, b, now)
		}
	})
}

func TestRetryDelay(t *testing.T) {
	errBusy := errors.New("come back in 7 seconds")
	// waits returns the time before each call after the first.
	waits := func(t *testing.T, policy guard.RetryPolicy) []time.Duration {
		t.Helper()
		var list []time.Duration
		last := time.Time{}
		_, err := guard.Retry(policy, func(context.Context) (int, error) {
			if !last.IsZero() {
				list = append(list, time.Since(last))
			}
			last = time.Now()
			return 0, errBusy
		})(t.Context())
		check.Is(t, err, errBusy)
		return list
	}
	check.Bubble(t, "is the exact wait, also above Backoff.Max", func(t *testing.T) {
		var attempts []int
		got := waits(t, guard.RetryPolicy{
			Attempts: 4,
			Backoff:  tick.Backoff{Min: time.Second, Max: 2 * time.Second},
			Delay: func(attempt int, err error) time.Duration {
				check.Is(t, err, errBusy)
				attempts = append(attempts, attempt)
				return 7 * time.Second
			},
		})
		if !slices.Equal(got, []time.Duration{7 * time.Second, 7 * time.Second, 7 * time.Second}) || !slices.Equal(attempts, []int{1, 2, 3}) {
			t.Fatalf("got the waits %v for the attempts %v", got, attempts)
		}
	})
	check.Bubble(t, "0 or less leaves it to Backoff", func(t *testing.T) {
		got := waits(t, guard.RetryPolicy{
			Attempts: 4,
			Backoff:  tick.Backoff{Min: time.Second, Max: time.Second},
			Delay: func(attempt int, _ error) time.Duration {
				return []time.Duration{0, -time.Hour, time.Nanosecond}[attempt-1]
			},
		})
		for _, d := range got[:2] {
			if d < time.Second/2 || d > time.Second {
				t.Fatalf("got the waits %v", got)
			}
		}
		if got[2] != time.Nanosecond {
			t.Fatalf("got the waits %v", got)
		}
	})
	check.Bubble(t, "ends with the context", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		_, err := guard.Retry(guard.RetryPolicy{Attempts: 2, Backoff: soon(), Delay: func(int, error) time.Duration { return time.Hour }},
			check.Failure(errBusy))(ctx)
		check.Is(t, err, context.DeadlineExceeded)
		check.Elapsed(t, start, time.Second)
	})
	check.Bubble(t, "is not asked after the last attempt, or if RetryIf says no", func(t *testing.T) {
		never := func(int, error) time.Duration { t.Error("asked"); return 0 }
		_, err := guard.Retry(guard.RetryPolicy{Attempts: 1, Delay: never}, check.Failure(errBusy))(t.Context())
		check.Is(t, err, errBusy)
		_, err = guard.Retry(guard.RetryPolicy{Attempts: 2, Backoff: soon(), RetryIf: func(error) bool { return false }, Delay: never},
			check.Failure(errBusy))(t.Context())
		check.Is(t, err, errBusy)
	})
}
