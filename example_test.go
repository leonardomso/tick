package tick_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/batch"
	"github.com/leonardomso/tick/guard"
	"github.com/leonardomso/tick/pool"
)

func ExampleRun() {
	ctx := context.Background()
	loadUser := func(context.Context) (string, error) {
		return "Ada", nil
	}
	loadVisits := func(context.Context) (int, error) {
		return 3, nil
	}

	renderPage := func(_ context.Context, name string, count int) (string, error) {
		return fmt.Sprintf("%s: %d visits", name, count), nil
	}

	loadPage := func(ctx context.Context, g *tick.Group) (string, error) {
		user := g.Go("load-user", loadUser)
		visits := g.Go("load-visits", loadVisits)

		name, err := user.Wait() // a string
		if err != nil {
			return "", err
		}

		count, err := visits.Wait() // an int
		if err != nil {
			return "", err
		}

		return renderPage(ctx, name, count)
	}

	page, err := tick.Run(ctx, 8, loadPage)

	fmt.Println(page, err)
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
	exportAll := func(_ context.Context, g *tick.Group) (tick.None, error) {
		g.Go("export", func(context.Context) (tick.None, error) {
			time.Sleep(200 * time.Millisecond) // does not look at its context
			return tick.None{}, nil
		})
		return tick.None{}, nil
	}

	_, err := tick.Run(ctx, 1, exportAll)

	fmt.Println(err)
	// Output:
	// export ignores its cancel
	// <nil>
}

// A cleanup runs after all the tasks have ended.
func ExampleGroup_Cleanup() {
	ctx := context.Background()
	rows := []string{"Ada", "Grace", "Barbara"}
	var written atomic.Int32
	write := func(_ context.Context, row string) error {
		if row == "" {
			return errors.New("the row is empty")
		}
		written.Add(1)
		return nil
	}
	closeFile := func(context.Context) error {
		fmt.Println("close the file after", written.Load(), "rows")
		return nil
	}

	writeRows := func(_ context.Context, g *tick.Group) (tick.None, error) {
		g.Cleanup("close-file", closeFile) // runs after the last write

		for _, row := range rows {
			g.Go("write-row", func(ctx context.Context) (tick.None, error) {
				return tick.None{}, write(ctx, row)
			})
		}
		return tick.None{}, nil
	}

	_, err := tick.Run(ctx, 4, writeRows)

	fmt.Println(err)
	// Output:
	// close the file after 3 rows
	// <nil>
}

// A hook that measures each task.
func ExampleHook() {
	type startKey struct{}

	taskStart := func(ctx context.Context, _ tick.TaskInfo) context.Context {
		return context.WithValue(ctx, startKey{}, time.Now())
	}
	taskEnd := func(ctx context.Context, task tick.TaskInfo, err error) {
		start, _ := ctx.Value(startKey{}).(time.Time)
		slow := time.Since(start) > time.Minute
		fmt.Println(task.Name, "slow:", slow, "error:", err)
	}

	ctx := tick.WithHook(context.Background(), &tick.Hook{
		TaskStart: taskStart,
		TaskEnd:   taskEnd, // gets the context that taskStart returned
	})

	_, err := tick.Try(ctx, "load-user", func(context.Context) (string, error) {
		return "", errors.New("no such user")
	})
	fmt.Println(err)
	// Output:
	// load-user slow: false error: no such user
	// no such user
}

func ExampleRun_panic() {
	ctx := context.Background()
	divide := func(context.Context) (int, error) {
		panic("division by zero")
	}

	divideOnce := func(_ context.Context, g *tick.Group) (int, error) {
		return g.Go("divide", divide).Wait()
	}

	_, err := tick.Run(ctx, 2, divideOnce)

	if p, ok := errors.AsType[*tick.PanicError](err); ok {
		fmt.Println("task:", p.Task)
		fmt.Println("panic:", p.Value)
	}
	// Output:
	// task: divide
	// panic: division by zero
}

func ExampleRunAll() {
	ctx := context.Background()
	services := []string{"users", "payments", "search"}
	check := func(_ context.Context, service string) error {
		if service == "users" {
			return nil
		}
		return fmt.Errorf("%s is down", service)
	}

	checkAll := func(_ context.Context, g *tick.Group) (tick.None, error) {
		for _, service := range services {
			g.Go("check", func(ctx context.Context) (tick.None, error) {
				return tick.None{}, check(ctx, service)
			})
		}
		return tick.None{}, nil
	}

	_, err := tick.RunAll(ctx, 5, checkAll)

	fmt.Println(err)
	// Unordered output:
	// payments is down
	// search is down
}

// The first failure cancels the other tasks, and one of them cannot save its rows. Run
// would return only the first failure.
func ExampleRunJoin() {
	ctx := context.Background()
	copying := make(chan struct{})
	watchLock := func(context.Context) (tick.None, error) {
		<-copying
		return tick.None{}, errors.New("the lock is lost")
	}
	saveRows := func() error {
		return errors.New("the last 20 rows are not saved")
	}
	copyRows := func(ctx context.Context) (tick.None, error) {
		close(copying)
		<-ctx.Done() // copy rows until the cancel
		return tick.None{}, saveRows()
	}

	copyTable := func(_ context.Context, g *tick.Group) (tick.None, error) {
		g.Go("watch-lock", watchLock)
		g.Go("copy-rows", copyRows)
		return tick.None{}, nil
	}

	_, err := tick.RunJoin(ctx, 2, copyTable)

	fmt.Println(err)
	// Output:
	// the lock is lost
	// the last 20 rows are not saved
}

type poller struct {
	scope *tick.Scope
}

func startPoller(ctx context.Context) *poller {
	p := &poller{scope: tick.Open(ctx, 8)}
	group := p.scope.Group()
	tick.Every(group, "poll", time.Minute, tick.RestartPolicy{}, p.poll)
	return p
}

func (p *poller) poll(context.Context) error {
	p.scope.Go("read-news", readNews) // it can also start tasks later
	return nil
}

func (p *poller) stop(ctx context.Context) error {
	p.scope.Cancel() // the loop runs until somebody stops it
	return p.scope.Close(ctx)
}

func (p *poller) stopInTime(ctx context.Context) error {
	p.scope.Cancel() // the loop runs until somebody stops it
	return p.scope.Drain(ctx)
}

func readNews(context.Context) (tick.None, error) {
	return tick.None{}, nil
}

// A type with a start and a stop has no function that contains its work.
func ExampleOpen() {
	ctx := context.Background()

	p := startPoller(ctx)
	// The program works, and p polls at the same time.
	err := p.stop(ctx)

	fmt.Println("stopped:", err)
	// Output: stopped: <nil>
}

// The program must stop in time, although a task ignores its context.
func ExampleScope_Drain() {
	ctx := context.Background()
	release := make(chan struct{})
	exportOrders := func(context.Context) (tick.None, error) {
		<-release // it does not look at its context
		return tick.None{}, nil
	}

	exports := tick.Open(ctx, 4)
	exports.Go("export-orders", exportOrders)

	stopCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	err := exports.Drain(stopCtx)

	unfinished, ok := errors.AsType[*tick.UnfinishedError](err)
	if ok {
		fmt.Println("still running:", unfinished.Running)
	}

	close(release)
	fmt.Println("closed:", exports.Close(ctx))
	// Output:
	// still running: [export-orders]
	// closed: <nil>
}

// A loop never ends by itself, so cancel it first.
func ExampleScope_Drain_loop() {
	ctx := context.Background()
	p := startPoller(ctx)

	stopCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	err := p.stopInTime(stopCtx)

	fmt.Println("stopped:", err)
	// Output: stopped: <nil>
}

// stopScope waits for the tasks, at most for finish and stop together.
func stopScope(scope *tick.Scope, finish, stop time.Duration) error {
	finishCtx, cancelFinish := context.WithTimeout(context.Background(), finish)
	defer cancelFinish()
	err := scope.Drain(finishCtx)

	unfinished, ok := errors.AsType[*tick.UnfinishedError](err)
	if !ok {
		return err // all tasks have ended
	}

	log.Println("cancel the tasks:", unfinished.Running)
	scope.Cancel()

	stopCtx, cancelStop := context.WithTimeout(context.Background(), stop)
	defer cancelStop()
	return scope.Drain(stopCtx)
}

// Let the tasks finish, cancel the rest, and never miss the deadline.
func ExampleScope_Drain_thenCancel() {
	exportOrders := func(ctx context.Context) (tick.None, error) {
		<-ctx.Done() // it hangs, but it obeys its cancel
		fmt.Println("the export was canceled")
		return tick.None{}, ctx.Err()
	}

	exports := tick.Open(context.Background(), 4)
	exports.Go("export-orders", exportOrders)

	err := stopScope(exports, 20*time.Millisecond, 10*time.Second)

	fmt.Println("stopped:", err)
	// Output:
	// the export was canceled
	// stopped: <nil>
}

// The signal does not cancel the tasks, so they can finish.
func ExampleScope_Drain_signal() {
	ctx := context.Background()
	exportOrders := func(ctx context.Context) (tick.None, error) {
		time.Sleep(50 * time.Millisecond) // the signal comes before the end
		fmt.Println("exported, with the error of its context:", ctx.Err())
		return tick.None{}, nil
	}
	closeFile := func(context.Context) error {
		fmt.Println("close the file")
		return nil
	}

	// In a real program, use signal.NotifyContext here.
	signalCtx, stopSignals := context.WithTimeout(ctx, 10*time.Millisecond)
	defer stopSignals()

	// The tasks must not end with the signal, so that they can finish.
	exports := tick.Open(context.WithoutCancel(signalCtx), 4)
	exports.Group().Cleanup("close-file", closeFile)
	exports.Go("export-orders", exportOrders)

	<-signalCtx.Done()
	err := stopScope(exports, 20*time.Second, 5*time.Second)

	fmt.Println("stopped:", err)
	// Output:
	// exported, with the error of its context: <nil>
	// close the file
	// stopped: <nil>
}

func ExampleMap() {
	ctx := context.Background()
	loadUser := func(_ context.Context, id int) (string, error) {
		return fmt.Sprint("user ", id), nil
	}

	ids := []int{7, 8, 9}
	users, err := tick.Map(ctx, 4, "load-user", ids, loadUser)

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
				defer func() {
					<-slots
					if v := recover(); v != nil { // or the program stops
						stack := debug.Stack()
						cancel(fmt.Errorf("user %d: %v\n%s", id, v, stack))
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
	ctx := context.Background()

	checkPort := func(_ context.Context, port int) error {
		if port > 65535 {
			return fmt.Errorf("port %d is too high", port)
		}
		return nil
	}

	ports := []int{80, 443, 99999}
	err := tick.ForEach(ctx, 4, "check-port", ports, checkPort)

	fmt.Println(err)
	// Output: port 99999 is too high
}

func ExampleForEachIndex() {
	ctx := context.Background()

	squares := make([]int, 4)
	square := func(_ context.Context, i int) error {
		squares[i] = i * i // no other call uses this index
		return nil
	}

	err := tick.ForEachIndex(ctx, tick.PerCPU(), "square", len(squares), square)

	fmt.Println(squares, err)
	// Output: [0 1 4 9] <nil>
}

func ExampleMapAll() {
	ctx := context.Background()

	parsePrice := func(_ context.Context, text string) (int, error) {
		return strconv.Atoi(text)
	}

	texts := []string{"10", "free", "30"}
	results, err := tick.MapAll(ctx, 4, "parse-price", texts, parsePrice)

	for i, result := range results {
		if result.Err != nil {
			fmt.Println(texts[i], "is not a price")
			continue
		}
		fmt.Println(result.Value)
	}

	fmt.Println(err)
	// Output:
	// 10
	// free is not a price
	// 30
	// strconv.Atoi: parsing "free": invalid syntax
}

func ExampleCollect() {
	ctx := context.Background()
	pages := [][]string{{"a.txt", "b.txt"}, {"notes.txt"}}
	size := func(_ context.Context, file string) (int, error) {
		return len(file), nil
	}

	measureFiles := func(_ context.Context, c *tick.Collector[int]) error {
		for _, page := range pages { // each page can be a request of its own
			for _, file := range page {
				c.Go("size", func(ctx context.Context) (int, error) {
					return size(ctx, file)
				})
			}
		}
		return nil
	}

	sizes, err := tick.Collect(ctx, 4, measureFiles)

	fmt.Println(sizes, err)
	// Output: [5 5 9] <nil>
}

func ExampleCollectAll() {
	ctx := context.Background()
	files := []string{"a.txt", "", "notes.txt"}
	size := func(_ context.Context, file string) (int, error) {
		if file == "" {
			return 0, errors.New("no such file")
		}
		return len(file), nil
	}
	measureFiles := func(_ context.Context, c *tick.Collector[int]) error {
		for _, file := range files {
			c.Go("size", func(ctx context.Context) (int, error) {
				return size(ctx, file)
			})
		}
		return nil
	}

	results, err := tick.CollectAll(ctx, 4, measureFiles)

	for i, result := range results {
		if result.Err != nil {
			fmt.Println("file", i, "failed:", result.Err)
			continue
		}
		fmt.Println("file", i, "has size", result.Value)
	}

	fmt.Println(err)
	// Output:
	// file 0 has size 5
	// file 1 failed: no such file
	// file 2 has size 9
	// no such file
}

func ExampleTry() {
	ctx := context.Background()

	parse := func(context.Context) (int, error) {
		panic("bad input")
	}

	_, err := tick.Try(ctx, "parse", parse)
	fmt.Println(err)
	// Output: tick: task "parse" panicked: bad input
}

func ExampleStream() {
	ctx := context.Background()
	lines := strings.SplitSeq("to be\nor\nnot to be", "\n")
	countWords := func(_ context.Context, line string) (int, error) {
		return len(strings.Fields(line)), nil
	}

	counts := tick.Stream(ctx, 2, "count-words", lines, countWords)
	for count, err := range counts {
		if err != nil {
			fmt.Println("failed:", err)
			break
		}
		fmt.Println(count)
	}
	// Output:
	// 2
	// 1
	// 3
}

func ExampleStreamUnordered() {
	ctx := context.Background()
	cities := []string{"Oslo", "Lima", "Rome"}
	ping := func(_ context.Context, city string) (string, error) {
		if city == "Oslo" {
			time.Sleep(50 * time.Millisecond) // a slow server
		}
		return city, nil
	}

	answers := tick.StreamUnordered(ctx, 2, "ping", slices.Values(cities), ping)
	for city, err := range answers {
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
	ctx := context.Background()
	writeTitle := func(context.Context) (string, error) {
		return "Report", nil
	}
	writePage := func(_ context.Context, page int) (string, error) {
		return fmt.Sprint("page ", page), nil
	}
	writeSummary := func(context.Context) (string, error) {
		return "Summary", nil
	}

	buildReport := func(_ context.Context, s *tick.Pusher[string]) error {
		s.Go("title", writeTitle)
		for page := range 2 {
			s.Go("page", func(ctx context.Context) (string, error) {
				return writePage(ctx, page+1)
			})
		}
		s.Go("summary", writeSummary)
		return nil
	}

	for part, err := range tick.StreamTasks(ctx, 2, buildReport) {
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
	// Summary
}

// The slower server is canceled.
func ExampleRace() {
	ctx := context.Background()
	askServerA := func(ctx context.Context) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}
	askServerB := func(context.Context) (string, error) {
		return "answer of B", nil
	}

	answer, err := tick.Race(ctx, 2, "ask-server", askServerA, askServerB)

	fmt.Println(answer, err)
	// Output: answer of B <nil>
}

func ExampleLoop() {
	ctx := context.Background()
	queue := []string{"a", "b"}

	writeNext := func(context.Context) error {
		if len(queue) == 0 {
			return tick.ErrStop
		}
		fmt.Println("write", queue[0])
		queue = queue[1:]
		return nil
	}
	policy := tick.RestartPolicy{
		MaxPanics:  3,
		Backoff:    tick.Backoff{Min: time.Second, Max: time.Minute},
		ResetAfter: time.Hour,
	}

	startWriter := func(_ context.Context, g *tick.Group) (tick.None, error) {
		tick.Loop(g, "writer", policy, writeNext)
		return tick.None{}, nil
	}

	_, err := tick.Run(ctx, 1, startWriter)

	fmt.Println(err)
	// Output:
	// write a
	// write b
	// <nil>
}

func ExampleEvery() {
	ctx := context.Background()
	interval := 10 * time.Millisecond

	beats := 0
	heartbeat := func(context.Context) error {
		beats++
		fmt.Println("beat", beats)
		if beats == 3 {
			return tick.ErrStop
		}
		return nil
	}

	startHeartbeat := func(_ context.Context, g *tick.Group) (tick.None, error) {
		tick.Every(g, "heartbeat", interval, tick.RestartPolicy{}, heartbeat)
		return tick.None{}, nil
	}

	_, err := tick.Run(ctx, 1, startHeartbeat)

	fmt.Println(err)
	// Output:
	// beat 1
	// beat 2
	// beat 3
	// <nil>
}

// A side task runs while the main task works, and ends with it.
func Example_sideTask() {
	ctx := context.Background()

	ctx, stop := context.WithCancel(ctx)
	defer stop()

	keepLock := func(context.Context) error {
		// Tell the other machines that this one still has the lock.
		return nil
	}

	writeReport := func(context.Context) (string, error) {
		return "12 orders", nil
	}

	work := func(_ context.Context, g *tick.Group) (string, error) {
		tick.Every(g, "keep-lock", time.Second, tick.RestartPolicy{}, keepLock)

		report, err := g.Go("write-report", writeReport).Wait()
		if err != nil {
			return "", err
		}

		stop() // the report is complete, so keep-lock can end
		return report, nil
	}

	report, err := tick.Run(ctx, 2, work)

	fmt.Println(report, err)
	// Output: 12 orders <nil>
}

// Nested groups share the three workers of one pool.
func Example_sharedLimit() {
	ctx := context.Background()

	database := pool.New("database", pool.Policy{
		Workers: 3,
		Queue:   0,
	})

	countOrders := func(ctx context.Context, city string) (int, error) {
		query := func(context.Context) (int, error) {
			return len(city), nil
		}
		return database.Go(ctx, query).Wait()
	}

	countCountry := func(ctx context.Context, cities []string) ([]int, error) {
		return tick.Map(ctx, tick.NoLimit, "count-orders", cities, countOrders)
	}

	countries := [][]string{{"Lima", "Cusco"}, {"Oslo", "Bergen"}}
	counts, err := tick.Map(
		ctx, tick.NoLimit, "count-country", countries, countCountry,
	)

	fmt.Println(counts, err)
	fmt.Println(database.Shutdown(ctx))
	// Output:
	// [[4 5] [4 6]] <nil>
	// <nil>
}

// A client for an unreliable service. The innermost wrapper is the one closest
// to the network; docs/guide.md gives the reason for the order.
func Example_client() {
	ctx := context.Background()
	fetch := func(context.Context) (string, error) {
		return "answer", nil
	}

	// Create these when the program starts. All requests share them.
	limiter := guard.NewRateLimiter(guard.RatePolicy{
		Count: 100,
		Per:   time.Second,
		Burst: 10,
	})
	breaker := guard.NewBreaker(guard.BreakerPolicy{
		Failures: 5,
		Cooldown: 30 * time.Second,
	})

	serviceIsUp := func(err error) bool {
		return !errors.Is(err, guard.ErrBreakerOpen)
	}
	policy := guard.RetryPolicy{
		Attempts: 3,
		Backoff:  tick.Backoff{Min: 50 * time.Millisecond, Max: time.Second},
		RetryIf:  serviceIsUp,
	}

	call := guard.Timeout(2*time.Second, fetch)       // one deadline per request
	call = limiter.Wrap(call)                         // one turn per request
	call = guard.Hedge(300*time.Millisecond, 2, call) // a second copy if slow
	call = breaker.Wrap(call)                         // one result for both copies
	call = guard.Retry(policy, call)                  // asks the breaker each time

	answer, err := call(ctx)

	fmt.Println(answer, err)
	// Output: answer <nil>
}

// A service that runs until its context ends, then stops in order: the server,
// the tasks, the pool, and last the batcher that the pool uses.
func Example_service() {
	// In a real service, use signal.NotifyContext here.
	ctx, stop := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer stop()

	save := func(_ context.Context, paths []string) ([]struct{}, error) {
		return make([]struct{}, len(paths)), nil
	}
	refresh := func(context.Context) error {
		return nil
	}

	// Each part gets its own time to stop.
	type shutdown = func(context.Context) error
	within := func(d time.Duration, f shutdown) shutdown {
		return func(ctx context.Context) error {
			ctx, cancel := context.WithTimeout(ctx, d)
			defer cancel()
			return f(ctx)
		}
	}

	// One slot for each of the three long tasks: http, http-stop and refresh.
	serve := func(ctx context.Context, g *tick.Group) (tick.None, error) {
		// The batcher is registered first, so it stops last.
		writer := batch.New("save", save, batch.Policy{
			MaxSize: 500,
			MaxWait: 2 * time.Millisecond,
			Limit:   4,
		})
		g.Cleanup("stop-writer", within(time.Second, writer.Shutdown))

		jobs := pool.New("jobs", pool.Policy{
			Workers: 8,
			Queue:   1000,
		})
		g.Cleanup("stop-jobs", within(2*time.Second, jobs.Shutdown))

		handle := func(w http.ResponseWriter, r *http.Request) {
			saveVisit := func(ctx context.Context) (tick.None, error) {
				return writer.Do(ctx, r.URL.Path)
			}

			// The task must not end with the request.
			taskCtx := context.WithoutCancel(r.Context())
			_, err := jobs.TryGo(taskCtx, saveVisit)
			if err != nil {
				http.Error(w, "busy", http.StatusServiceUnavailable)
			}
		}

		listener, err := new(net.ListenConfig).Listen(ctx, "tcp", "127.0.0.1:0")
		if err != nil {
			return tick.None{}, err
		}
		server := &http.Server{
			Handler:           http.HandlerFunc(handle),
			ReadHeaderTimeout: time.Second,
			// Requests have the hook of ctx, but do not end with it.
			BaseContext: func(net.Listener) context.Context {
				return context.WithoutCancel(ctx)
			},
		}
		stopServer := within(2*time.Second, server.Shutdown)

		g.Go("http", func(context.Context) (tick.None, error) {
			err := server.Serve(listener)
			if errors.Is(err, http.ErrServerClosed) {
				return tick.None{}, nil
			}
			return tick.None{}, err
		})
		g.Go("http-stop", func(ctx context.Context) (tick.None, error) {
			<-ctx.Done()
			return tick.None{}, stopServer(context.WithoutCancel(ctx))
		})

		policy := tick.RestartPolicy{MaxPanics: 3}
		tick.Every(g, "refresh", time.Second, policy, refresh)
		return tick.None{}, nil
	}

	_, err := tick.Run(ctx, 3, serve)

	fmt.Println("stopped:", err)
	// Output: stopped: <nil>
}
