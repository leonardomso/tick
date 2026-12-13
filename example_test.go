package tick_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"runtime/debug"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/batch"
	"github.com/leonardomso/tick/guard"
	"github.com/leonardomso/tick/pool"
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

// A task that ignores its context makes Run wait. The hook gets the name of that task.
func ExampleWithHook() {
	ctx := tick.WithHook(context.Background(), &tick.Hook{
		StuckAfter: 20 * time.Millisecond, // 0 means 10 seconds
		Stuck: func(_ context.Context, task tick.TaskInfo) {
			fmt.Println(task.Name, "ignores its cancel")
		},
	})
	ctx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	_, err := tick.Run(ctx, 1, func(g *tick.Group) (struct{}, error) {
		g.Go("export", func(context.Context) (struct{}, error) {
			time.Sleep(200 * time.Millisecond) // does not look at its context
			return struct{}{}, nil
		})
		return struct{}{}, nil
	})
	fmt.Println(err)
	// Output:
	// export ignores its cancel
	// <nil>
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
	ctx := context.Background()
	loadUser := func(_ context.Context, id int) (string, error) { return fmt.Sprint("user ", id), nil }

	users, err := tick.Map(ctx, 4, "load-user", []int{7, 8, 9}, loadUser)
	fmt.Println(users, err)
	// Output: [user 7 user 8 user 9] <nil>
}

// The same work as in ExampleMap, without tick.
func Example_byHand() {
	loadUser := func(_ context.Context, id int) (string, error) {
		if id < 0 {
			return "", fmt.Errorf("no user %d", id)
		}
		return fmt.Sprint("user ", id), nil
	}

	loadUsers := func(ctx context.Context, ids []int) ([]string, error) {
		ctx, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)
		users := make([]string, len(ids))
		slots := make(chan struct{}, 4) // at most 4 at a time
		var wg sync.WaitGroup
		for i, id := range ids {
			slots <- struct{}{}
			wg.Go(func() {
				defer func() { <-slots }()
				defer func() {
					if v := recover(); v != nil { // if not, the whole program stops
						cancel(fmt.Errorf("load-user %d panicked: %v\n%s", id, v, debug.Stack()))
					}
				}()
				user, err := loadUser(ctx, id)
				if err != nil {
					cancel(err) // stop the others
					return
				}
				users[i] = user
			})
		}
		wg.Wait()
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		return users, nil
	}
	fmt.Println(loadUsers(context.Background(), []int{7, 8, 9}))
	// Output: [user 7 user 8 user 9] <nil>
}

func ExampleForEach() {
	err := tick.ForEach(context.Background(), 4, "check port", []int{80, 443, 99999},
		func(_ context.Context, port int) error {
			if port > 65535 {
				return fmt.Errorf("port %d is too high", port)
			}
			return nil
		})
	fmt.Println(err)
	// Output: port 99999 is too high
}

func ExampleForEachIndex() {
	squares := make([]int, 4)
	err := tick.ForEachIndex(context.Background(), tick.PerCPU(), "square", len(squares),
		func(_ context.Context, i int) error {
			squares[i] = i * i // each index goes to one call, so this needs no lock
			return nil
		})
	fmt.Println(squares, err)
	// Output: [0 1 4 9] <nil>
}

func ExampleMapAll() {
	results, err := tick.MapAll(context.Background(), 4, "parse", []string{"1", "two", "3"},
		func(_ context.Context, s string) (int, error) { return strconv.Atoi(s) })
	for i, r := range results {
		if r.Err != nil {
			fmt.Println(i, "failed")
			continue
		}
		fmt.Println(i, r.Value)
	}
	fmt.Println(err)
	// Output:
	// 0 1
	// 1 failed
	// 2 3
	// strconv.Atoi: parsing "two": invalid syntax
}

func ExampleCollect() {
	ctx := context.Background()
	pages := [][]string{{"a.txt", "b.txt"}, {"notes.txt"}}
	size := func(_ context.Context, file string) (int, error) { return len(file), nil }

	sizes, err := tick.Collect(ctx, 4, func(_ context.Context, c *tick.Collector[int]) error {
		for _, files := range pages { // each page can be a request of its own
			for _, file := range files {
				c.Go("size", func(ctx context.Context) (int, error) { return size(ctx, file) })
			}
		}
		return nil
	})
	fmt.Println(sizes, err)
	// Output: [5 5 9] <nil>
}

func ExampleCollectAll() {
	results, err := tick.CollectAll(context.Background(), tick.NoLimit, func(_ context.Context, c *tick.Collector[int]) error {
		for _, s := range []string{"1", "two", "3"} {
			c.Go("parse", func(context.Context) (int, error) { return strconv.Atoi(s) })
		}
		return nil
	})
	for i, r := range results {
		fmt.Println(i, r.Value, r.Err != nil)
	}
	fmt.Println(err)
	// Output:
	// 0 1 false
	// 1 0 true
	// 2 3 false
	// strconv.Atoi: parsing "two": invalid syntax
}

func ExampleTry() {
	parse := func(context.Context) (int, error) { panic("bad input") }

	_, err := tick.Try(context.Background(), "parse", parse)
	fmt.Println(err)
	// Output: tick: task "parse" panicked: bad input
}

func ExampleStream() {
	words := func(yield func(string) bool) {
		for _, w := range []string{"one", "three", "seven"} {
			if !yield(w) {
				return
			}
		}
	}
	length := func(_ context.Context, w string) (int, error) { return len(w), nil }

	for n, err := range tick.Stream(context.Background(), 2, "length", words, length) {
		if err != nil {
			fmt.Println("failed:", err)
			break
		}
		fmt.Println(n)
	}
	// Output:
	// 3
	// 5
	// 5
}

func ExampleStreamUnordered() {
	cities := []string{"Oslo", "Lima", "Rome"}
	ping := func(_ context.Context, city string) (string, error) {
		if city == "Oslo" {
			time.Sleep(50 * time.Millisecond) // a slow server
		}
		return city, nil
	}

	for city, err := range tick.StreamUnordered(context.Background(), 2, "ping", slices.Values(cities), ping) {
		if err != nil {
			fmt.Println("failed:", err)
			break
		}
		fmt.Println(city)
	}
	// Output:
	// Lima
	// Rome
	// Oslo
}

func ExampleStreamTasks() {
	report := tick.StreamTasks(context.Background(), 2, func(_ context.Context, s *tick.Pusher[string]) error {
		s.Go("title", func(context.Context) (string, error) { return "Report", nil })
		for page := range 2 {
			s.Go("page", func(context.Context) (string, error) { return fmt.Sprint("page ", page+1), nil })
		}
		return nil
	})
	for part, err := range report {
		if err != nil {
			fmt.Println("failed:", err)
			break
		}
		fmt.Println(part)
	}
	// Output:
	// Report
	// page 1
	// page 2
}

func ExampleRace() {
	// Ask two replicas, and use the first answer. The slower one is canceled.
	slow := func(ctx context.Context) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}
	fast := func(context.Context) (string, error) { return "from replica b", nil }

	answer, err := tick.Race(context.Background(), 2, "replica", slow, fast)
	fmt.Println(answer, err)
	// Output: from replica b <nil>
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

		listener, err := new(net.ListenConfig).Listen(ctx, "tcp", "127.0.0.1:0")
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
