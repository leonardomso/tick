package tick_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/batch"
	"github.com/leonardomso/tick/guard"
	"github.com/leonardomso/tick/pool"
)

// A client for an unreliable service. The innermost wrapper is the one closest
// to the network; docs/guide.md gives the reason for the order.
func Example_client() {
	limiter := guard.NewRateLimiter(100, time.Second, 10)
	breaker := guard.NewBreaker(guard.BreakerPolicy{Failures: 5, Cooldown: 30 * time.Second})
	policy := guard.RetryPolicy{
		Attempts: 3,
		Backoff:  tick.Backoff{Min: 50 * time.Millisecond, Max: time.Second},
		RetryIf:  func(err error) bool { return !errors.Is(err, guard.ErrBreakerOpen) },
	}
	fetch := func(context.Context) (string, error) { return "answer", nil }

	call := guard.Timeout(2*time.Second, fetch)       // each request has its own deadline
	call = limiter.Wrap(call)                         // each request takes a turn
	call = guard.Hedge(300*time.Millisecond, 2, call) // a slow request gets a second copy
	call = breaker.Wrap(call)                         // both copies count as one result
	call = guard.Retry(policy, call)                  // each attempt asks the breaker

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
		writer := batch.New("save", save, 500, batch.MaxWait(2*time.Millisecond), 4)
		g.Cleanup("stop-writer", within(time.Second, writer.Shutdown)) // registered first, runs last
		jobs := pool.New("jobs", 8, 1000)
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
