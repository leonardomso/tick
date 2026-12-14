# tick

[![Go Reference](https://pkg.go.dev/badge/github.com/leonardomso/tick.svg)](https://pkg.go.dev/github.com/leonardomso/tick)

tick is a Go library for structured concurrency. It runs many things at the same time, without lost errors, forgotten goroutines or surprise crashes.

It has goroutine groups, a parallel `Map`, streams and a worker pool. For calls to other services, it has retry, a circuit breaker, a rate limiter, batching and shared calls. It needs only the standard library.

```sh
go get github.com/leonardomso/tick
```

Suppose that you must load some users, at most 4 at a time, and stop at the first error:

```go
ids := []int{7, 8, 9}
users, err := tick.Map(ctx, 4, "load-user", ids, loadUser)
```

That is all. The results are in order. No goroutine is left when `Map` returns. If `loadUser` panics, you get an error and your program continues.

## At a glance

**You have a few tasks:**

- Use [`tick.Run`](#run) if you need the results of several different tasks.
- Use [`tick.RunAll`](#runall) if you want to see every error, and not only the first one.
- Use [`tick.RunJoin`](#runjoin) if the first failure must stop the others, and you want their errors too.
- Use [`tick.Collect`](#collect) if you find the tasks while you work, such as the files on each page of a list.
- Use [`tick.CollectAll`](#collectall) if you do the same, but one failure must not stop the others.
- Use [`tick.Race`](#race) if you can get the same answer in more than one way, and want the fastest.
- Use [`tick.Try`](#try) if you have one risky call, and a panic in it must not stop your program.

**You have many items:**

- Use [`tick.Map`](#map) if you want one result for each item of a slice.
- Use [`tick.ForEach`](#foreach) if your function has no result.
- Use [`tick.ForEachIndex`](#foreachindex) if you want to change the items of a slice.
- Use [`tick.MapAll`](#mapall) if some items can fail, and you still want the rest.
- Use [`tick.Stream`](#stream) if there are too many items for the memory, or if they never end.
- Use [`tick.StreamUnordered`](#streamunordered) if one slow item must not hold back the others.
- Use [`tick.StreamTasks`](#streamtasks) if you want the results of different tasks one by one, in order.

**You have work that repeats:**

- Use [`tick.Loop`](#loop) if a worker must run until the program stops, also after a panic.
- Use [`tick.Every`](#every) if something must happen at a fixed interval.
- Use [`tick.Open`](#open) if the work belongs to a type with a start and a stop, and not to a function.

**You want to know what happens:**

- Use [`tick.PanicError`](#find-a-panic) to find the task that panicked.
- Use [`tick.WithHook`](#see-each-task) to measure each task, and to [find a task that hangs](#find-a-task-that-hangs).
- Use [`tick.ErrNotStarted`](#know-if-it-is-safe-to-try-again) to know if you can try again.

**You have a service:**

- Use [`pool.Pool`](pool/README.md) if work must continue after the request has its answer.
- Use [`Pool.GoKey`](pool/README.md#keep-the-order-of-each-key) if the events of one customer must stay in order.
- Use [`batch.Batcher`](batch/README.md) if many requests each write one row, and one large write is faster.
- Use [`share.Share`](share/README.md) if many requests ask for the same thing at the same moment.
- Use [`guard.Timeout`](guard/README.md#timeout) if a call can take forever.
- Use [`guard.Retry`](guard/README.md#retry) if a call fails now and then.
- Use [`guard.Hedge`](guard/README.md#hedge) if a few calls are much slower than the rest.
- Use [`guard.Breaker`](guard/README.md#breaker) if a service can be down, and your calls make it worse.
- Use [`guard.RateLimiter`](guard/README.md#ratelimiter) if a service allows only some calls each second.
- Use [`tickotel.NewHook`](tickotel/README.md) if you want to see each task in OpenTelemetry.

The examples on this page leave out the setup. [example_test.go](example_test.go) has each one complete, and the tests run them.

Do you use conc today? [Move from conc](docs/from-conc.md) has the tick code for each of its functions.

## Why not just use go?

The `go` statement is easy to write and hard to finish. It starts a goroutine and gives you nothing back. These four problems are then yours.

### Somebody must wait

It is easy to start a goroutine and forget it. It can run after the request has ended, use a closed connection, or never stop.

In tick, each goroutine has an owner. `Run`, `Map` and the others return only after all their goroutines have ended.

### One panic stops everything

A panic in a goroutine stops the whole program, with all its other requests. Your HTTP server cannot catch it, because it is in another goroutine.

tick catches the panic and returns it as an error, with the name of the task and the stack. So you can [find the bug](#find-a-panic), and the other requests continue.

### Errors get lost

`go` ignores what your function returns. You need a channel or a lock for the error, and a way to stop the others.

tick returns the first error and cancels the tasks that still run. If you want all the errors, choose a function that ends in `All`.

### Nothing sets a limit

A loop with `go` in it can start 10 goroutines or 100,000. The database then gets 100,000 queries at once.

Each function of tick asks you for a limit. [The guide](docs/guide.md#choose-a-limit) helps you to choose it.

### The same work by hand

This is the code for the example at the top, without tick:

```go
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
```

Each line is there for a reason, and it is easy to forget one. With tick it is one call of [`Map`](#map).

## Run a few tasks

### Run

A page needs a user and a number of visits. They come from two services, and the page should not wait for one and then for the other. Start both, and then read both results:

```go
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
```

`loadPage` is the body of the group. It gets two things: a context, which ends at the first failure, and the group, which starts tasks. Give this context to everything that the body calls, such as `renderPage`. With the outer context, the body would not see that a task has failed, and `Run` would return late.

Each task keeps its own type, so `name` is a string and `count` is an int. If one task fails, `Run` cancels the other one. It returns when both have ended.

The number 8 is the limit: at most 8 tasks run at the same time. If 8 already run, `g.Go` waits until one of them ends.

A task has two methods:

| Method | Use it if |
|---|---|
| `Wait()` | You need the result |
| `WaitContext(ctx)` | You also want to stop waiting when `ctx` ends. The task itself continues |

The tasks often share something that you must close after the last one, such as a file. Register that with `g.Cleanup`:

```go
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
```

A function that has no result returns `tick.None{}` and its error.

Cleanups run after all the tasks, also after a failure or a panic. The last one runs first, as with `defer`. Their context never ends, so set a timeout inside if a cleanup can hang.

Reference: [`tick.Run`](https://pkg.go.dev/github.com/leonardomso/tick#Run), [`tick.Group`](https://pkg.go.dev/github.com/leonardomso/tick#Group), [`Group.Go`](https://pkg.go.dev/github.com/leonardomso/tick#Group.Go), [`Group.Cleanup`](https://pkg.go.dev/github.com/leonardomso/tick#Group.Cleanup), [`tick.Task`](https://pkg.go.dev/github.com/leonardomso/tick#Task), [`tick.None`](https://pkg.go.dev/github.com/leonardomso/tick#None)

### RunAll

You check five services before a release. Three of them are down. With `Run` you see one problem, fix it, and then see the next one. `RunAll` lets each task finish and returns all the errors:

```go
checkAll := func(_ context.Context, g *tick.Group) (tick.None, error) {
	for _, service := range services {
		g.Go("check", func(ctx context.Context) (tick.None, error) {
			return tick.None{}, check(ctx, service)
		})
	}
	return tick.None{}, nil
}

_, err := tick.RunAll(ctx, 5, checkAll)
```

A panic still stops the other tasks, because it is a bug.

Reference: [`tick.RunAll`](https://pkg.go.dev/github.com/leonardomso/tick#RunAll)

### RunJoin

You copy a table while another task watches a lock. The lock is lost, so the copy must stop. While it stops, it cannot save its last rows. `Run` tells you only about the lock. `RunJoin` also cancels at the first failure, but it returns the errors of all the tasks:

```go
copyTable := func(_ context.Context, g *tick.Group) (tick.None, error) {
	g.Go("watch-lock", watchLock)
	g.Go("copy-rows", copyRows)
	return tick.None{}, nil
}

_, err := tick.RunJoin(ctx, 2, copyTable)
```

| | The first failure | You get |
|---|---|---|
| [`Run`](#run) | Cancels the others | The first failure |
| [`RunJoin`](#runjoin) | Cancels the others | Each failure, the first one first |
| [`RunAll`](#runall) | Does not cancel | Each failure |

A task that only returns `ctx.Err()` after the cancel is no failure.

Reference: [`tick.RunJoin`](https://pkg.go.dev/github.com/leonardomso/tick#RunJoin)

### Collect

An API gives you its files page by page. You want the size of each file, but you do not know how many there are. `Collect` lets you start the tasks while you find them:

```go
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
```

The results have the order of the calls of `Go`. The first failure cancels the others. It also ends the context of your function. Pass that context to the request for the next page, so that it stops too.

If you already have all the files in a slice, [`Map`](#map) is shorter.

Reference: [`tick.Collect`](https://pkg.go.dev/github.com/leonardomso/tick#Collect), [`tick.Collector`](https://pkg.go.dev/github.com/leonardomso/tick#Collector), [`Collector.Go`](https://pkg.go.dev/github.com/leonardomso/tick#Collector.Go)

### CollectAll

One of the files is broken. With `Collect` you lose the sizes of all the others. `CollectAll` takes the same function, and gives each task its own [`Result`](#results), with a value or an error:

```go
results, err := tick.CollectAll(ctx, 4, measureFiles)

for i, result := range results {
	if result.Err != nil {
		fmt.Println("file", i, "failed:", result.Err)
		continue
	}
	fmt.Println("file", i, "has size", result.Value)
}
```

`err` has all the errors, and is nil if every task succeeded.

Reference: [`tick.CollectAll`](https://pkg.go.dev/github.com/leonardomso/tick#CollectAll)

### Race

The same data is on two servers. One of them is slow today, but you do not know which one. Ask both, and use the first answer:

```go
answer, err := tick.Race(ctx, 2, "ask-server", askServerA, askServerB)
```

The first success cancels the other tasks. `Race` fails only if all the tasks fail, and then returns all their errors.

With a limit of 1, the tasks run one after another until one succeeds. Use this if the second server is only a reserve.

If most calls are fast, a second call each time is a waste. Then use [`guard.Hedge`](guard/README.md#hedge), which starts the second call only if the first one is slow.

Reference: [`tick.Race`](https://pkg.go.dev/github.com/leonardomso/tick#Race)

### Try

You call code that you do not trust, such as a parser for files of users. If it panics, you want an error and not a crash:

```go
parse := func(context.Context) (int, error) {
	panic("bad input")
}

_, err := tick.Try(ctx, "parse", parse)
fmt.Println(err)
```

`Try` starts no goroutine. It calls the function on yours.

Reference: [`tick.Try`](https://pkg.go.dev/github.com/leonardomso/tick#Try)

## Work through many items

### Map

You have a slice of IDs, and loading them one by one is too slow:

```go
ids := []int{7, 8, 9}
users, err := tick.Map(ctx, 4, "load-user", ids, loadUser)
```

At most 4 calls run at the same time. The results have the same order as the items. The first failure cancels the other calls, and you get only the error.

tick does not add the item to your error. So `loadUser` must say which user it could not load.

Reference: [`tick.Map`](https://pkg.go.dev/github.com/leonardomso/tick#Map)

### ForEach

This is `Map` for a function that only does something, such as a check or a delete:

```go
checkPort := func(_ context.Context, port int) error {
	if port > 65535 {
		return fmt.Errorf("port %d is too high", port)
	}
	return nil
}

ports := []int{80, 443, 99999}
err := tick.ForEach(ctx, 4, "check-port", ports, checkPort)
```

Reference: [`tick.ForEach`](https://pkg.go.dev/github.com/leonardomso/tick#ForEach)

### ForEachIndex

You want to write into a slice from several goroutines, without a lock. `ForEachIndex` gives each index to exactly one call, so two calls never write to the same place:

```go
squares := make([]int, 4)
square := func(_ context.Context, i int) error {
	squares[i] = i * i // no other call uses this index
	return nil
}

err := tick.ForEachIndex(ctx, tick.PerCPU(), "square", len(squares), square)
```

Reference: [`tick.ForEachIndex`](https://pkg.go.dev/github.com/leonardomso/tick#ForEachIndex)

### MapAll

You read 1000 prices from a file, and 3 of them are not numbers. `Map` would stop at the first one. `MapAll` continues, and tells you what happened to each item:

```go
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
```

Reference: [`tick.MapAll`](https://pkg.go.dev/github.com/leonardomso/tick#MapAll)

### Results

`MapAll` and `CollectAll` return one `Result` for each item or task, in order. `Value` is what your function returned, and `Err` says what went wrong. The error next to the slice joins all the errors, so one check tells you if everything worked.

A panic is a bug, so it still stops the other items. Those that never ran have an error that matches [`ErrNotStarted`](#know-if-it-is-safe-to-try-again).

Reference: [`tick.Result`](https://pkg.go.dev/github.com/leonardomso/tick#Result)

### Stream

You read a file of 10 GB, or a queue that never ends. The items do not fit in a slice, so `Map` cannot help. `Stream` reads an item only when there is room for its result:

```go
counts := tick.Stream(ctx, 2, "count-words", lines, countWords)
for count, err := range counts {
	if err != nil {
		fmt.Println("failed:", err)
		break
	}
	fmt.Println(count)
}
```

`lines` is any sequence of type `iter.Seq`, such as the result of `strings.Lines`, or `maps.Keys` for a map. The memory stays small, however long it is. The results have the order of the items. The first failure is the last value that you get. You can leave the loop at any time: `Stream` then cancels its calls and waits for them.

The limit counts the calls that run and the results that you have not read. So it must be a real number: the streams panic with `NoLimit`.

Reference: [`tick.Stream`](https://pkg.go.dev/github.com/leonardomso/tick#Stream)

### StreamUnordered

You ask many servers, and one of them needs a minute. In order, its answer holds back all the answers after it. `StreamUnordered` gives you each result as soon as it is ready:

```go
answers := tick.StreamUnordered(ctx, 2, "ping", slices.Values(cities), ping)
for city, err := range answers {
	if err != nil {
		fmt.Println("failed:", err)
		break
	}
	fmt.Println(city)
}
```

A result does not say which item it came from. If you need that, return the item too. The first failure ends the stream, and you do not get the results that come after it.

Reference: [`tick.StreamUnordered`](https://pkg.go.dev/github.com/leonardomso/tick#StreamUnordered)

### StreamTasks

You build a report with a title, some pages and a summary. Each part is different work, and you want to send each one as soon as it can go out, in the correct order:

```go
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
```

Nothing starts before the `range`.

`s.Go` waits while the limit is reached. So do not call it in the loop that reads the results.

Reference: [`tick.StreamTasks`](https://pkg.go.dev/github.com/leonardomso/tick#StreamTasks), [`tick.Pusher`](https://pkg.go.dev/github.com/leonardomso/tick#Pusher), [`Pusher.Go`](https://pkg.go.dev/github.com/leonardomso/tick#Pusher.Go)

## Repeat work

### Loop

A worker takes jobs from a queue until the program stops. One bad job makes it panic. The worker must not die quietly, and it must not restart without end:

```go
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
```

`g` is the group of a [`Run`](#run). What your function returns decides what happens next:

| Your function | `Loop` |
|---|---|
| Returns nil | Calls it again at once. So the function must wait until it has work |
| Returns `ErrStop` | Ends without an error |
| Returns another error, also one that is joined with `ErrStop` | Fails the group with that error |
| Panics | Reports the panic, waits, and continues. After too many panics it fails the group |

`Loop` also ends when the context of the group ends. If your function then returns only `ctx.Err()`, this is no failure. But if it could not save its work and says so, the group fails. The `RestartPolicy` says how many panics are too many:

| Setting | Meaning |
|---|---|
| `MaxPanics` | The number of panics that the loop survives. With 0, the first one fails the group |
| `Backoff` | [The wait after a panic](#choose-the-wait-between-attempts) |
| `ResetAfter` | The count of panics starts again at 0 if this much time passes without one. With 0, it never does |

A loop holds one slot of its group until it ends. Add one to the limit for each loop.

Reference: [`tick.Loop`](https://pkg.go.dev/github.com/leonardomso/tick#Loop), [`tick.RestartPolicy`](https://pkg.go.dev/github.com/leonardomso/tick#RestartPolicy), [`tick.ErrStop`](https://pkg.go.dev/github.com/leonardomso/tick#ErrStop)

### Every

You refresh a cache each minute, or send a heartbeat. `Every` keeps the schedule, and it never runs two calls at the same time:

```go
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
```

The first call is at once. If a call takes longer than the interval, `Every` skips the times that it missed. Errors, panics and the slot work as in [`Loop`](#loop).

A heartbeat must often stop when other work is complete. [The guide](docs/guide.md#stop-a-side-task-with-the-main-task) shows how.

Reference: [`tick.Every`](https://pkg.go.dev/github.com/leonardomso/tick#Every)

### Open

You write a type with `Start` and `Stop`, such as a client that polls a server. No function contains its work, so [`Run`](#run) has no place. `Open` gives you a group that lives in a struct:

```go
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
```

| Method | What it does |
|---|---|
| `Go` | Starts a task, as `Group.Go` does. After `Close` or `Drain`, the task gets an error that matches `ErrClosed` |
| `Group` | Returns the group, for `Loop`, `Every` and `Cleanup` |
| `Context` | Returns the context of the tasks. It ends after the first failure |
| `Cancel` | Asks the tasks to stop, and does not wait |
| `Close` | Refuses new tasks, waits for the others, and returns their errors as [`RunJoin`](#runjoin) does |
| `Drain` | The same, but it cancels nothing, and [returns when its context ends](#stop-a-scope-in-time) |

- **End each scope.** `Run` cannot forget to wait, but you can. So use `Run` if you have the choice.
- **Call `Cancel` first if a task never ends by itself**, such as a loop. `Close` alone would wait for it.
- **Give `Close` a context with a timeout.** If it ends first, `Close` cancels the tasks, waits for them, and returns an error. A task that ignores the cancel makes it wait longer.
- **The first failure cancels all tasks.** Use a [`pool`](pool/README.md) for tasks that do not depend on each other, such as those of requests.

Reference: [`tick.Open`](https://pkg.go.dev/github.com/leonardomso/tick#Open), [`tick.Scope`](https://pkg.go.dev/github.com/leonardomso/tick#Scope), [`Scope.Go`](https://pkg.go.dev/github.com/leonardomso/tick#Scope.Go), [`Scope.Group`](https://pkg.go.dev/github.com/leonardomso/tick#Scope.Group), [`Scope.Context`](https://pkg.go.dev/github.com/leonardomso/tick#Scope.Context), [`Scope.Cancel`](https://pkg.go.dev/github.com/leonardomso/tick#Scope.Cancel), [`Scope.Close`](https://pkg.go.dev/github.com/leonardomso/tick#Scope.Close)

#### Stop a scope in time

Your platform gives the program 30 seconds to stop. One task ignores its cancel, so `Close` waits for it without end. `Drain` waits too, but it returns when its context ends. The tasks go on, and the error names them:

```go
exports := tick.Open(ctx, 4)
exports.Go("export-orders", exportOrders)

stopCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
defer cancel()
err := exports.Drain(stopCtx)

unfinished, ok := errors.AsType[*tick.UnfinishedError](err)
if ok {
	fmt.Println("still running:", unfinished.Running)
}
```

Choose how to end a scope:

| The tasks | The program can wait | The program must stop in time |
|---|---|---|
| End by themselves | `Close` | `Drain` |
| Are loops | `Cancel`, and then `Close` | `Cancel`, and then `Drain` |

- **Make a new context for `Drain`.** The context of a signal has already ended, and `Drain` would return at once.
- **Log the error.** Its `UnfinishedError` has the names of the tasks in `Running`. It also has each failure until then.
- **Register a file or a connection with `Cleanup`.** After a `Drain` that gave up, the tasks still use it. The cleanups run only in a later `Close` or `Drain` that sees the end of all tasks.
- **Do not count on `Drain` for work that must never be canceled**, such as a payment. Another task that fails still cancels it. Use a [`pool`](pool/README.md#stop-without-a-cancel).

**[Stop a program in time](docs/shutdown.md)** has the complete code, with a signal and with two deadlines. It also has the mistakes that you can avoid.

Reference: [`Scope.Drain`](https://pkg.go.dev/github.com/leonardomso/tick#Scope.Drain), [`tick.UnfinishedError`](https://pkg.go.dev/github.com/leonardomso/tick#UnfinishedError)

### Choose the wait between attempts

A service is down, and 1000 callers try again at the same moment. That can bring it down a second time. A `Backoff` makes each wait longer, and a little different for each caller. `Loop`, `Every` and [`guard.Retry`](guard/README.md#retry) use it.

| Setting | Meaning |
|---|---|
| `Min` | The first wait. It doubles each time. With 0, there is no wait. `guard.Retry` does not accept 0 |
| `Max` | The longest wait. With 0, there is no maximum |

tick makes each wait shorter by a random part of up to one half.

Reference: [`tick.Backoff`](https://pkg.go.dev/github.com/leonardomso/tick#Backoff)

## When something goes wrong

### Find a panic

Your log says "division by zero", and 50 tasks divide something. Which one was it? A panic comes back as an error that knows its task:

```go
if p, ok := errors.AsType[*tick.PanicError](err); ok {
	fmt.Println("task:", p.Task)
	fmt.Println("panic:", p.Value)
}
```

| Field | Meaning |
|---|---|
| `Task` | The name of the task. For one of many items it has the index, such as `load-user[3]` |
| `Value` | The value that the code passed to `panic` |
| `Stack` | The stack at the panic, with the file and the line. Write it to your log |

Some panics can come when nobody reads the error, such as in a pool. tick reports those [to the hook or the log](docs/guide.md#find-each-panic).

Reference: [`tick.PanicError`](https://pkg.go.dev/github.com/leonardomso/tick#PanicError)

### Find a task that hangs

Your program does not stop, and you do not know why. Often one task ignores its context. tick must wait for it, but after 10 seconds it writes the name of that task to the log. To handle these reports yourself, set a hook:

```go
ctx := tick.WithHook(context.Background(), &tick.Hook{
	StuckAfter: 20 * time.Millisecond, // 0 means 10 seconds
	Stuck: func(_ context.Context, task tick.TaskInfo) {
		fmt.Println(task.Name, "ignores its cancel")
	},
})
```

[The guide](docs/guide.md#find-each-stuck-task) explains the reports, and how to find the cause.

### See each task

Your service is slow today. Which task needs the time? Set a hook, and tick calls it for each task:

```go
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
```

Use this `ctx` for all your work. Nested work gets the hook from it. Each field is optional:

| Field | When tick calls it |
|---|---|
| `TaskStart` | Before a task runs. It returns the context for the task |
| `TaskEnd` | After a task ended, with its error |
| `Panicked` | After a panic that [might otherwise stay hidden](docs/guide.md#find-each-panic). Without it, the panic goes to the log |
| `Lost` | When a task of a pool failed, and [nobody read its error](docs/guide.md#find-each-lost-error). Also for a task that came after `Close` of a [scope](#open), or failed after [`Drain`](#stop-a-scope-in-time) gave up. Without it, the log gets the error |
| `Stuck` | When a task [ignores its cancel](#find-a-task-that-hangs). Without it, the log gets a warning |
| `StuckAfter` | Not a function: how long tick waits before it calls `Stuck`. 0 means 10 seconds |

`TaskInfo` has the `Name` of the task. The functions can run at the same time, so protect what they share.

If you use OpenTelemetry, [`tickotel`](tickotel/README.md) has a hook for you.

Reference: [`tick.WithHook`](https://pkg.go.dev/github.com/leonardomso/tick#WithHook), [`tick.Hook`](https://pkg.go.dev/github.com/leonardomso/tick#Hook), [`tick.TaskInfo`](https://pkg.go.dev/github.com/leonardomso/tick#TaskInfo)

### Know if it is safe to try again

A call failed. Did the payment go out or not? If the error matches `ErrNotStarted`, the work never ran, so you can try again:

| Error | What it means |
|---|---|
| [`ErrNotStarted`](https://pkg.go.dev/github.com/leonardomso/tick#ErrNotStarted) | The task never ran. For a function with several tasks, at least one of them never ran |
| [`PanicError`](https://pkg.go.dev/github.com/leonardomso/tick#PanicError) | A bug in the task. Do not try again |
| [`ErrClosed`](https://pkg.go.dev/github.com/leonardomso/tick#ErrClosed) | The task came after `Close` or `Drain` of its [scope](#open), or `Close` had to cancel the work |
| [`UnfinishedError`](https://pkg.go.dev/github.com/leonardomso/tick#UnfinishedError) | [`Drain`](#stop-a-scope-in-time) had no more time. The tasks still run |
| [`ErrGoexit`](https://pkg.go.dev/github.com/leonardomso/tick#ErrGoexit) | The task called `runtime.Goexit`, as `t.FailNow` does in a test |
| `context.Canceled`, `context.DeadlineExceeded` | The work was cut, and can have had an effect |

[The guide](docs/guide.md#handle-an-error) has the order in which to check them.

## Rules

- **Choose the limit for the slowest part.** For work that computes, use [`tick.PerCPU()`](https://pkg.go.dev/github.com/leonardomso/tick#PerCPU). For a service, use what it can handle. Use [`tick.NoLimit`](https://pkg.go.dev/github.com/leonardomso/tick#NoLimit) only for a short list. A [`Limit`](https://pkg.go.dev/github.com/leonardomso/tick#Limit) is a number, so you can write 4. If several groups use one service, [share one limit](docs/guide.md#share-one-limit-between-several-groups).
- **Give each task a fixed name, such as `load-user`.** The name appears in panics, in the hook and in traces. Keep IDs out of it, and put them in your errors.
- **Watch the context.** Go cannot stop a goroutine from the outside. tick cancels the context and then waits. A task that ignores its context makes its caller wait.
- **Count the long tasks.** A task holds a slot of its group until it returns. Give the group one slot for each task that runs until the end.
- **Use a new `Run` for nested work.** A task that calls `Go` on its own full group waits for itself.
- **Add details to your errors.** tick returns the error of a task without changes. It adds the name of the task only to panics and to tasks that never ran.
- **Expect a panic for a wrong setting.** A limit of 0 can never work, so tick panics at once, where you made the mistake. A nil function does the same when you create a batcher, a `Share` or a wrapper of `guard`.

## Benchmarks

The time and the allocations of the same work, with 4 CPUs. Lower is better:

| Work | tick | [conc](https://github.com/sourcegraph/conc) | Plain goroutines |
|---|---|---|---|
| One small task | **135 ns**, 1 | 299 ns, 2 | 246 ns, 1 |
| 8 small tasks | 3.5 us, 14 | 3.4 us, 29 | **1.7 us**, 9 |
| [`Map`](#map), 1000 small items | 10 us, 12 | 24 us, 23 | 9 us, 34 |
| [`ForEach`](#foreach), 1000 small items | **8 us**, 11 | 18 us, 20 | |
| [`MapAll`](#mapall), 1000 small items | **17 us**, 14 | 1062 us, 4398 | |
| [`Collect`](#collect), 1000 small tasks | **195 us**, 2009 | 1057 us, 4391 | |
| [`Stream`](#stream), 1000 small items | **159 us**, 32 | 502 us, 3041 | 399 us, 53 |
| [`StreamTasks`](#streamtasks), 1000 small tasks | **208 us**, 1037 | 503 us, 3041 | |

A row without a bold number has no clear winner. conc has no function like `MapAll`, so that row uses its result pool. For groups, the table has the conc pool with a context, as in tick.

- These tasks do almost nothing, so the table shows only the cost of the library. With real work, the difference is small.
- tick is not always the fastest. Plain goroutines win for a few tiny tasks. conc wins for many tasks of about 30 us in a group. pond wins for pool tasks without a result.
- [docs/benchmarks.md](docs/benchmarks.md) has all the numbers, the cases where tick is slower, and the way to measure.

## Requirements

tick needs Go 1.27 and uses only the standard library. Before v1.0.0, a new minor version can change names. The list of changes of each version names every such change.

## Read next

| You want to | Read |
|---|---|
| Combine several parts, or write a service that stops cleanly | [Guide](docs/guide.md) |
| Stop a program before its platform kills it | [Stop a program in time](docs/shutdown.md) |
| Move from conc | [From conc](docs/from-conc.md) |
| Look up the exact behavior of a function | [Reference](https://pkg.go.dev/github.com/leonardomso/tick), or `go doc -all github.com/leonardomso/tick` |
| Know why tick works as it does | [Design](docs/design.md) |
| Know what a word means here | [Glossary](GLOSSARY.md) |
| Change tick | [AGENTS.md](AGENTS.md) |

[MIT license](LICENSE)
