package combine_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"runtime"
	"slices"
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

// service has one of each part that lives longer than a call.
type service struct {
	pool    *pool.Pool
	batcher *batch.Batcher[int, int]
	share   *share.Share[int, int]
	guarded func(context.Context) (int, error)

	live atomic.Int64 // functions of the user that run now
}

// trouble is what a call of the user does: mostly work, and sometimes a failure, a
// panic, a Goexit, or a wait for a cancel that may never come.
func (s *service) trouble(ctx context.Context) (int, error) {
	s.live.Add(1)
	defer s.live.Add(-1)
	switch n := rand.IntN(200); {
	case n < 4:
		return 0, check.ErrBoom
	case n == 4:
		panic("load")
	case n == 5:
		runtime.Goexit()
	case n < 12:
		select {
		case <-ctx.Done():
			return 0, context.Cause(ctx)
		case <-time.After(time.Millisecond):
		}
	case n < 60:
		time.Sleep(time.Duration(rand.IntN(100)) * time.Microsecond)
	case n < 100:
		runtime.Gosched()
	}
	return 1, nil
}

func startService() *service {
	s := &service{}
	s.pool = pool.New("pool", pool.Policy{Workers: 1 + rand.IntN(8), Queue: rand.IntN(32)})
	s.batcher = batch.New("batch", func(ctx context.Context, items []int) ([]int, error) {
		_, err := s.trouble(ctx)
		return slices.Clone(items), err
	}, batch.Policy{MaxSize: 1 + rand.IntN(8), MaxWait: time.Duration(rand.IntN(200)) * time.Microsecond, Limit: tick.Limit(1 + rand.IntN(4))})
	s.share = share.New("share", func(ctx context.Context, key int) (int, error) {
		_, err := s.trouble(ctx)
		return key, err
	})
	breaker := guard.NewBreaker(guard.BreakerPolicy{Failures: 3, Cooldown: time.Millisecond})
	limiter := guard.NewRateLimiter(guard.RatePolicy{Count: 10_000, Per: 10 * time.Millisecond, Burst: 100})
	call := limiter.Wrap(guard.Timeout(5*time.Millisecond, s.trouble))
	call = breaker.Wrap(guard.Hedge(200*time.Microsecond, 2, call))
	s.guarded = guard.Retry(guard.RetryPolicy{Attempts: 3, Backoff: tick.Backoff{Min: time.Microsecond, Max: time.Millisecond}}, call)
	return s
}

// request is one request of a client. It returns the errors that it got, and an error
// of its own if a part of tick gave a wrong result.
func (s *service) request(ctx context.Context) (got []error, wrong error) {
	items := make([]int, rand.IntN(20))
	for i := range items {
		items[i] = i
	}
	limit := tick.Limit(1 + rand.IntN(6))
	same := func(ctx context.Context, i int) (int, error) { _, err := s.trouble(ctx); return i, err }
	switch rand.IntN(12) {
	case 0:
		s.pool.Go(context.WithoutCancel(ctx), s.trouble) // nobody waits for it
	case 1:
		_, err := s.pool.Go(ctx, s.trouble).Wait()
		got = append(got, err)
	case 2:
		_, err := s.pool.TryGo(ctx, s.trouble)
		got = append(got, err)
	case 3:
		key := rand.IntN(1000)
		v, err := s.batcher.Do(ctx, key)
		got = append(got, err)
		if err == nil && v != key {
			wrong = fmt.Errorf("the batcher gave %d for %d", v, key)
		}
	case 4:
		key := rand.IntN(4)
		v, err := s.share.Do(ctx, key)
		got = append(got, err)
		if err == nil && v != key {
			wrong = fmt.Errorf("the share gave %d for %d", v, key)
		}
	case 5:
		_, err := s.pool.Go(ctx, s.guarded).Wait() // a Goexit in a wrapper ends its caller
		got = append(got, err)
	case 6:
		results, err := tick.Map(ctx, limit, "map", items, same)
		got = append(got, err)
		if err == nil && !slices.Equal(results, items) {
			wrong = fmt.Errorf("the map gave %v", results)
		}
	case 7:
		next := 0
		for v, err := range tick.Stream(ctx, limit, "stream", slices.Values(items), same) {
			got = append(got, err)
			if err == nil && v != next {
				wrong = fmt.Errorf("the stream gave %d in place of %d", v, next)
			}
			if next++; rand.IntN(50) == 0 {
				break
			}
		}
	case 8:
		_, err := tick.Race(ctx, limit, "race", s.trouble, s.trouble, s.trouble)
		got = append(got, err)
	case 9:
		wrong = s.ordered(ctx, items)
	case 10:
		failed := false
		var results []int
		for v, err := range tick.StreamUnordered(ctx, limit, "unordered", slices.Values(items), same) {
			if err != nil {
				got, failed = append(got, err), true
				continue
			}
			results = append(results, v)
		}
		slices.Sort(results)
		if !failed && !slices.Equal(results, items) {
			wrong = fmt.Errorf("the unordered stream gave %v", results)
		}
	case 11:
		results := make([]int, len(items))
		err := tick.ForEachIndex(ctx, limit, "each", len(items), func(ctx context.Context, i int) error {
			_, err := s.trouble(ctx)
			results[i] = i
			return err
		})
		got = append(got, err)
		if err == nil && !slices.Equal(results, items) {
			wrong = fmt.Errorf("the loop over the indexes gave %v", results)
		}
	}
	return got, wrong
}

// ordered gives the pool a task for each item, all with one key. They must run in order,
// also if some of them fail.
func (s *service) ordered(ctx context.Context, items []int) (wrong error) {
	key := rand.IntN(4)
	var last atomic.Int64
	tasks := make([]*tick.Task[int], 0, len(items))
	for _, item := range items {
		tasks = append(tasks, s.pool.GoKey(ctx, key, func(ctx context.Context) (int, error) {
			if before := last.Swap(int64(item)); before > int64(item) {
				return 0, fmt.Errorf("the task %d ran after %d", item, before)
			}
			return s.trouble(ctx)
		}))
	}
	for _, task := range tasks {
		if _, err := task.Wait(); !expected(err) {
			wrong = err
		}
	}
	return wrong
}

// expected reports whether the calls of this test can cause err.
func expected(err error) bool {
	if err == nil {
		return true
	}
	if p, ok := errors.AsType[*tick.PanicError](err); ok {
		return p.Value == "load"
	}
	return slices.ContainsFunc([]error{
		check.ErrBoom, tick.ErrGoexit, context.Canceled, context.DeadlineExceeded,
		pool.ErrFull, pool.ErrClosed, batch.ErrClosed, guard.ErrBreakerOpen,
	}, func(e error) bool { return errors.Is(err, e) })
}

// round runs a service with clients for a moment, and then shuts it down while some of
// them still send requests. It returns the number of requests.
func round(t *testing.T) int64 {
	t.Helper()
	s := startService()
	var requests atomic.Int64
	ctx, cancel := context.WithTimeout(t.Context(), time.Duration(rand.IntN(200))*time.Millisecond)
	defer cancel()
	_, err := tick.Run(context.WithoutCancel(ctx), 32, func(_ context.Context, g *tick.Group) (check.None, error) {
		for range 31 {
			g.Go("client", func(context.Context) (check.None, error) {
				for ctx.Err() == nil {
					its, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Duration(rand.IntN(3000))*time.Microsecond)
					got, wrong := s.request(its)
					cancel()
					requests.Add(1)
					if wrong != nil {
						return check.None{}, wrong
					}
					for _, err := range got {
						if !expected(err) {
							return check.None{}, fmt.Errorf("a request got: %w", err)
						}
					}
				}
				return check.None{}, nil
			})
		}
		g.Go("shutdown", func(context.Context) (check.None, error) {
			time.Sleep(time.Duration(rand.IntN(250)) * time.Millisecond)
			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(rand.IntN(2000))*time.Microsecond)
			defer cancel()
			if err := errors.Join(s.pool.Shutdown(ctx), s.batcher.Shutdown(ctx)); err != nil && !expected(err) {
				return check.None{}, fmt.Errorf("a shutdown got: %w", err)
			}
			return check.None{}, nil
		})
		return check.None{}, nil
	})
	check.Nil(t, err)
	if n := s.live.Load(); n != 0 {
		t.Fatalf("%d functions still run after everything returned", n)
	}
	if st := s.pool.Stats(); st.Running != 0 || st.Queued != 0 {
		t.Fatalf("the pool still has work after its shutdown: %+v", st)
	}
	return requests.Load()
}

// TestLoad uses all the parts together with the real clock, while calls fail, panic and
// are canceled. No request may hang or get a wrong result, and no goroutine or memory
// may stay behind. Set TICK_LOAD to a duration, such as 10m, for a long run.
func TestLoad(t *testing.T) {
	length := 500 * time.Millisecond
	if set := os.Getenv("TICK_LOAD"); set != "" {
		var err error
		length, err = time.ParseDuration(set)
		check.Nil(t, err)
	}
	old := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler)) // of many panics
	defer slog.SetDefault(old)

	heap := func() uint64 {
		var m runtime.MemStats
		runtime.GC() //nolint:revive // the test compares the memory that is still in use
		runtime.ReadMemStats(&m)
		return m.HeapAlloc
	}
	goroutines := runtime.NumGoroutine()
	var first uint64 // the heap after the program has warmed up
	var requests int64
	rounds := 0
	for start := time.Now(); time.Since(start) < length; rounds++ {
		requests += round(t)
		for wait := time.Now(); runtime.NumGoroutine() > goroutines; time.Sleep(time.Millisecond) {
			if time.Since(wait) > 5*time.Second {
				stacks := make([]byte, 1<<20)
				t.Fatalf("%d goroutines, and %d before the first round:\n%s",
					runtime.NumGoroutine(), goroutines, stacks[:runtime.Stack(stacks, true)])
			}
		}
		if rounds == 20 {
			first = heap()
		}
	}
	last := heap()
	if first != 0 && last > first+4<<20 {
		t.Errorf("the heap grew from %d to %d bytes", first, last)
	}
	t.Logf("%d rounds, %d requests, heap %d to %d bytes", rounds, requests, first, last)
}
