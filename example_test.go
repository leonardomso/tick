package tick_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/leonardomso/tick"
)

func ExampleRun() {
	loadUser := func(context.Context) (string, error) { return "Ada", nil }
	loadVisits := func(context.Context) (int, error) { return 3, nil }

	report, err := tick.Run(context.Background(), 8, func(g *tick.Group) (string, error) {
		user := g.Go("load-user", loadUser)       // *tick.Task[string]
		visits := g.Go("load-visits", loadVisits) // *tick.Task[int]

		u, err := user.Wait()
		if err != nil {
			return "", err
		}
		v, err := visits.Wait()
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s: %d visits", u, v), nil
	})
	fmt.Println(report, err)
	// Output: Ada: 3 visits <nil>
}

func ExampleRun_panic() {
	_, err := tick.Run(context.Background(), 2, func(g *tick.Group) (int, error) {
		return g.Go("divide", func(context.Context) (int, error) { panic("division by zero") }).Wait()
	})
	if p, ok := errors.AsType[*tick.PanicError](err); ok {
		fmt.Println(p.Task, "/", p.Value)
	}
	// Output: divide / division by zero
}

func ExampleRunAll() {
	_, err := tick.RunAll(context.Background(), 1, func(g *tick.Group) (struct{}, error) {
		for _, name := range []string{"a", "b"} {
			g.Go("check", func(context.Context) (struct{}, error) {
				return struct{}{}, fmt.Errorf("%s is down", name)
			})
		}
		return struct{}{}, nil
	})
	fmt.Println(err)
	// Output:
	// a is down
	// b is down
}

func ExampleMap() {
	lengths, err := tick.Map(context.Background(), 4, "length", []string{"one", "three"},
		func(_ context.Context, s string) (int, error) { return len(s), nil })
	fmt.Println(lengths, err)
	// Output: [3 5] <nil>
}

func ExampleRetry() {
	calls := 0
	load := func(context.Context) (string, error) {
		if calls++; calls < 3 {
			return "", errors.New("busy")
		}
		return "loaded", nil
	}
	policy := tick.RetryPolicy{Attempts: 5, Backoff: tick.Backoff{Min: time.Millisecond, Max: time.Second}}
	v, err := tick.Retry(policy, tick.Timeout(2*time.Second, load))(context.Background())
	fmt.Println(v, err, calls)
	// Output: loaded <nil> 3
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

func ExamplePool() {
	pool := tick.NewPool("callbacks", tick.Workers(8), tick.Queue(1000))

	task := pool.Go(context.Background(), func(context.Context) (string, error) { return "sent", nil })
	fmt.Println(task.Wait())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	fmt.Println(pool.Shutdown(ctx))
	// Output:
	// sent <nil>
	// <nil>
}

func ExampleBatcher() {
	saveMany := func(_ context.Context, names []string) ([]int, error) {
		ids := make([]int, len(names))
		for i, name := range names {
			ids[i] = len(name)
		}
		return ids, nil
	}
	batcher := tick.NewBatcher("save", saveMany, tick.MaxSize(500), tick.MaxWait(2*time.Millisecond), tick.Limit(4))

	fmt.Println(batcher.Do(context.Background(), "Ada")) // called from many goroutines
	fmt.Println(batcher.Shutdown(context.Background()))
	// Output:
	// 3 <nil>
	// <nil>
}

// A client for an unreliable service. The innermost wrapper is the one closest
// to the network; docs/guide.md gives the reason for the order.
func Example_client() {
	limiter := tick.NewRateLimiter(100, time.Second, 10)
	breaker := tick.NewBreaker(tick.BreakerPolicy{Failures: 5, Cooldown: 30 * time.Second})
	policy := tick.RetryPolicy{
		Attempts: 3,
		Backoff:  tick.Backoff{Min: 50 * time.Millisecond, Max: time.Second},
		RetryIf:  func(err error) bool { return !errors.Is(err, tick.ErrBreakerOpen) },
	}
	fetch := func(context.Context) (string, error) { return "answer", nil }

	call := tick.Timeout(2*time.Second, fetch)       // each request has its own deadline
	call = limiter.Wrap(call)                        // each request takes a turn
	call = tick.Hedge(300*time.Millisecond, 2, call) // a slow request gets a second copy
	call = breaker.Wrap(call)                        // both copies count as one result
	call = tick.Retry(policy, call)                  // each attempt asks the breaker

	fmt.Println(call(context.Background()))
	// Output: answer <nil>
}

// A service that runs until its context ends, then stops in order: the server,
// the tasks, the pool, and last the batcher that the pool uses.
func Example_service() {
	// In a real service: signal.NotifyContext(context.Background(), os.Interrupt)
	ctx, stop := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer stop()

	within := func(d time.Duration, shutdown func(context.Context) error) func(context.Context) error {
		return func(ctx context.Context) error {
			ctx, cancel := context.WithTimeout(ctx, d)
			defer cancel()
			return shutdown(ctx)
		}
	}
	save := func(_ context.Context, rows []string) ([]struct{}, error) { return make([]struct{}, len(rows)), nil }
	refresh := func(context.Context) error { return nil }

	_, err := tick.Run(ctx, 3, func(g *tick.Group) (struct{}, error) { // one slot for each long task below
		writer := tick.NewBatcher("save", save, 500, tick.MaxWait(2*time.Millisecond), 4)
		g.Cleanup("stop-writer", within(time.Second, writer.Shutdown)) // registered first, runs last
		jobs := tick.NewPool("jobs", 8, 1000)
		g.Cleanup("stop-jobs", within(2*time.Second, jobs.Shutdown))

		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return struct{}{}, err
		}
		server := &http.Server{
			ReadHeaderTimeout: time.Second,
			// Requests get the Hook of ctx, but not its end: Shutdown lets
			// them finish.
			BaseContext: func(net.Listener) context.Context { return context.WithoutCancel(ctx) },
			Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				// The job outlives the request, so it must not end with it.
				_, err := jobs.TryGo(context.WithoutCancel(r.Context()), func(ctx context.Context) (struct{}, error) {
					return writer.Do(ctx, r.URL.Path)
				})
				if err != nil {
					http.Error(w, "busy", http.StatusServiceUnavailable)
				}
			}),
		}
		g.Go("http", func(context.Context) (struct{}, error) {
			if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
				return struct{}{}, err
			}
			return struct{}{}, nil
		})
		g.Go("http-stop", func(ctx context.Context) (struct{}, error) {
			<-ctx.Done()
			return struct{}{}, within(2*time.Second, server.Shutdown)(context.WithoutCancel(ctx))
		})
		tick.Every(g, "refresh", time.Second, tick.RestartPolicy{MaxPanics: 3}, refresh)
		return struct{}{}, nil
	})
	fmt.Println("stopped:", err)
	// Output: stopped: <nil>
}
