# tick

[![Go Reference](https://pkg.go.dev/badge/github.com/leonardomso/tick.svg)](https://pkg.go.dev/github.com/leonardomso/tick)

tick runs many things at the same time in Go, without lost errors, forgotten goroutines or surprise crashes.

```sh
go get github.com/leonardomso/tick
```

Suppose that you must load some users, at most 4 at a time, and stop at the first error:

```go
users, err := tick.Map(ctx, 4, "load-user", []int{7, 8, 9}, loadUser)
```

That is all. The results are in order. No goroutine is left when `Map` returns. If `loadUser` panics, you get an error and your program continues.

## At a glance

**You have a few tasks:**

- Use [`tick.Run`](#run) if you need the results of several different tasks.
- Use [`tick.RunAll`](#runall) if you want to see every error, and not only the first one.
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
```

Each line is there for a reason, and it is easy to forget one. With tick it is one call of [`Map`](#map).

## Run a few tasks

### Run

A page needs a user and a number of visits. They come from two services, and the page should not wait for one and then for the other. Start both, and then read both results:

```go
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
```

Each task keeps its own type, so `u` is a string and `v` is an int. If one task fails, `Run` cancels the other one. It returns when both have ended.

To close something after the tasks, such as a file, use `g.Cleanup`.

Reference: [`tick.Run`](https://pkg.go.dev/github.com/leonardomso/tick#Run), [`tick.Group`](https://pkg.go.dev/github.com/leonardomso/tick#Group), [`Group.Go`](https://pkg.go.dev/github.com/leonardomso/tick#Group.Go), [`Group.Cleanup`](https://pkg.go.dev/github.com/leonardomso/tick#Group.Cleanup), [`tick.Task`](https://pkg.go.dev/github.com/leonardomso/tick#Task)

### RunAll

You check five services before a release. Three of them are down. With `Run` you see one problem, fix it, and then see the next one. `RunAll` lets each task finish and returns all the errors:

```go
_, err := tick.RunAll(context.Background(), 1, func(g *tick.Group) (struct{}, error) {
	for _, name := range []string{"a", "b"} {
		g.Go("check", func(context.Context) (struct{}, error) {
			return struct{}{}, fmt.Errorf("%s is down", name)
		})
	}
	return struct{}{}, nil
})
```

A panic still stops the other tasks, because it is a bug.

Reference: [`tick.RunAll`](https://pkg.go.dev/github.com/leonardomso/tick#RunAll)

### Collect

An API gives you its files page by page. You want the size of each file, but you do not know how many there are. `Collect` lets you start the tasks while you find them:

```go
sizes, err := tick.Collect(ctx, 4, func(_ context.Context, c *tick.Collector[int]) error {
	for _, files := range pages { // each page can be a request of its own
		for _, file := range files {
			c.Go("size", func(ctx context.Context) (int, error) { return size(ctx, file) })
		}
	}
	return nil
})
```

The results have the order of the calls of `Go`. The first failure cancels the others.

Reference: [`tick.Collect`](https://pkg.go.dev/github.com/leonardomso/tick#Collect), [`tick.Collector`](https://pkg.go.dev/github.com/leonardomso/tick#Collector), [`Collector.Go`](https://pkg.go.dev/github.com/leonardomso/tick#Collector.Go)

### CollectAll

You import a list, and some lines are bad. One bad line must not throw away the good ones. `CollectAll` gives each task its own [`Result`](#results), with a value or an error:

```go
results, err := tick.CollectAll(context.Background(), tick.NoLimit, func(_ context.Context, c *tick.Collector[int]) error {
	for _, s := range []string{"1", "two", "3"} {
		c.Go("parse", func(context.Context) (int, error) { return strconv.Atoi(s) })
	}
	return nil
})
```

Reference: [`tick.CollectAll`](https://pkg.go.dev/github.com/leonardomso/tick#CollectAll)

### Race

The same data is on two servers. One of them is slow today, but you do not know which one. Ask both, and use the first answer:

```go
answer, err := tick.Race(context.Background(), 2, "replica", slow, fast)
```

The first success cancels the other tasks. `Race` fails only if all the tasks fail.

If most calls are fast, a second call each time is a waste. Then use [`guard.Hedge`](guard/README.md#hedge), which starts the second call only if the first one is slow.

Reference: [`tick.Race`](https://pkg.go.dev/github.com/leonardomso/tick#Race)

### Try

You call code that you do not trust, such as a parser for files of users. If it panics, you want an error and not a crash:

```go
_, err := tick.Try(context.Background(), "parse", parse)
```

`Try` starts no goroutine. It calls the function on yours.

Reference: [`tick.Try`](https://pkg.go.dev/github.com/leonardomso/tick#Try)

## Work through many items

### Map

You have a slice of IDs, and loading them one by one is too slow:

```go
users, err := tick.Map(ctx, 4, "load-user", []int{7, 8, 9}, loadUser)
```

At most 4 calls run at the same time. The results have the same order as the items. The first failure cancels the other calls.

Reference: [`tick.Map`](https://pkg.go.dev/github.com/leonardomso/tick#Map)

### ForEach

This is `Map` for a function that only does something, such as a check or a delete:

```go
err := tick.ForEach(context.Background(), 4, "check port", []int{80, 443, 99999},
	func(_ context.Context, port int) error {
		if port > 65535 {
			return fmt.Errorf("port %d is too high", port)
		}
		return nil
	})
```

Reference: [`tick.ForEach`](https://pkg.go.dev/github.com/leonardomso/tick#ForEach)

### ForEachIndex

You want to write into a slice from several goroutines, without a lock. `ForEachIndex` gives each index to exactly one call, so two calls never write to the same place:

```go
squares := make([]int, 4)
err := tick.ForEachIndex(context.Background(), tick.PerCPU(), "square", len(squares),
	func(_ context.Context, i int) error {
		squares[i] = i * i // each index goes to one call, so this needs no lock
		return nil
	})
```

Reference: [`tick.ForEachIndex`](https://pkg.go.dev/github.com/leonardomso/tick#ForEachIndex)

### MapAll

You send 1000 emails, and 3 addresses are wrong. `Map` would stop at the first one. `MapAll` continues, and tells you what happened to each item:

```go
results, err := tick.MapAll(context.Background(), 4, "parse", []string{"1", "two", "3"},
	func(_ context.Context, s string) (int, error) { return strconv.Atoi(s) })
for i, r := range results {
	if r.Err != nil {
		fmt.Println(i, "failed")
		continue
	}
	fmt.Println(i, r.Value)
}
```

Reference: [`tick.MapAll`](https://pkg.go.dev/github.com/leonardomso/tick#MapAll)

### Results

`MapAll` and `CollectAll` return one `Result` for each item or task, in order. `Value` is what your function returned, and `Err` says what went wrong. The error next to the slice joins all the errors, so one check tells you if everything worked.

Reference: [`tick.Result`](https://pkg.go.dev/github.com/leonardomso/tick#Result)

### Stream

You read a file of 10 GB, or a queue that never ends. The items do not fit in a slice, so `Map` cannot help. `Stream` reads an item only when there is room for its result:

```go
for n, err := range tick.Stream(context.Background(), 2, "length", words, length) {
	if err != nil {
		fmt.Println("failed:", err)
		break
	}
	fmt.Println(n)
}
```

So the memory stays small, however long the input is. The results have the order of the items. You can leave the loop at any time: `Stream` then cancels its calls and waits for them.

Reference: [`tick.Stream`](https://pkg.go.dev/github.com/leonardomso/tick#Stream)

### StreamUnordered

You ask many servers, and one of them needs a minute. In order, its answer holds back all the answers after it. `StreamUnordered` gives you each result as soon as it is ready:

```go
for city, err := range tick.StreamUnordered(context.Background(), 2, "ping", slices.Values(cities), ping) {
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
report := tick.StreamTasks(context.Background(), 2, func(_ context.Context, s *tick.Pusher[string]) error {
	s.Go("title", func(context.Context) (string, error) { return "Report", nil })
	for page := range 2 {
		s.Go("page", func(context.Context) (string, error) { return fmt.Sprint("page ", page+1), nil })
	}
	return nil
})
```

Then range over `report`, as with `Stream`.

Reference: [`tick.StreamTasks`](https://pkg.go.dev/github.com/leonardomso/tick#StreamTasks), [`tick.Pusher`](https://pkg.go.dev/github.com/leonardomso/tick#Pusher), [`Pusher.Go`](https://pkg.go.dev/github.com/leonardomso/tick#Pusher.Go)

## Repeat work

### Loop

A worker takes jobs from a queue until the program stops. One bad job makes it panic. The worker must not die quietly, and it must not restart without end:

```go
tick.Loop(g, "writer", tick.RestartPolicy{MaxPanics: 3, Backoff: tick.Backoff{Min: time.Second}}, func(context.Context) error {
	if len(queue) == 0 {
		return tick.ErrStop
	}
	fmt.Println("write", queue[0])
	queue = queue[1:]
	return nil
})
```

`g` is the group of a [`Run`](#run). After a panic, `Loop` reports it, waits, and continues. After too many panics it fails the group. Return `ErrStop` to end the loop without an error.

`Loop` calls your function again at once. So the function must wait until it has work.

Reference: [`tick.Loop`](https://pkg.go.dev/github.com/leonardomso/tick#Loop), [`tick.RestartPolicy`](https://pkg.go.dev/github.com/leonardomso/tick#RestartPolicy), [`tick.Backoff`](https://pkg.go.dev/github.com/leonardomso/tick#Backoff), [`tick.ErrStop`](https://pkg.go.dev/github.com/leonardomso/tick#ErrStop)

### Every

You refresh a cache each minute, or send a heartbeat. `Every` keeps the schedule, and it never runs two calls at the same time:

```go
tick.Every(g, "heartbeat", 10*time.Millisecond, tick.RestartPolicy{}, func(context.Context) error {
	n++
	fmt.Println("beat", n)
	if n == 3 {
		return tick.ErrStop
	}
	return nil
})
```

If a call takes longer than the interval, `Every` skips the times that it missed.

Reference: [`tick.Every`](https://pkg.go.dev/github.com/leonardomso/tick#Every)

## When something goes wrong

### Find a panic

A panic comes back as an error. It knows which task it was, and where:

```go
if p, ok := errors.AsType[*tick.PanicError](err); ok {
	fmt.Println(p.Task, "/", p.Value)
}
```

`p.Stack` has the stack of the panic.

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

A hook can also see each task start and end, for your own metrics. [The guide](docs/guide.md#find-each-stuck-task) explains the reports.

Reference: [`tick.WithHook`](https://pkg.go.dev/github.com/leonardomso/tick#WithHook), [`tick.Hook`](https://pkg.go.dev/github.com/leonardomso/tick#Hook), [`tick.TaskInfo`](https://pkg.go.dev/github.com/leonardomso/tick#TaskInfo)

### Know if it is safe to try again

A call failed. Did the payment go out or not? If the error matches `ErrNotStarted`, the work never ran, so you can try again:

| Error | What it means |
|---|---|
| [`ErrNotStarted`](https://pkg.go.dev/github.com/leonardomso/tick#ErrNotStarted) | The task never ran. For a function with several tasks, at least one of them never ran |
| [`PanicError`](https://pkg.go.dev/github.com/leonardomso/tick#PanicError) | A bug in the task. Do not try again |
| [`ErrGoexit`](https://pkg.go.dev/github.com/leonardomso/tick#ErrGoexit) | The task called `runtime.Goexit`, as `t.FailNow` does in a test |
| `context.Canceled`, `context.DeadlineExceeded` | The work was cut, and can have had an effect |

[The guide](docs/guide.md#handle-an-error) has the order in which to check them.

## Rules

- **Choose the limit for the slowest part.** For work that computes, use [`tick.PerCPU()`](https://pkg.go.dev/github.com/leonardomso/tick#PerCPU). For a service, use what it can handle. Use [`tick.NoLimit`](https://pkg.go.dev/github.com/leonardomso/tick#NoLimit) only for a short list. A [`Limit`](https://pkg.go.dev/github.com/leonardomso/tick#Limit) is just a number.
- **Watch the context.** Go cannot stop a goroutine from the outside. tick cancels the context and then waits. A task that ignores its context makes its caller wait.
- **Count the long tasks.** A task holds a slot of its group until it returns. Give the group one slot for each task that runs until the end.
- **Use a new `Run` for nested work.** A task that calls `Go` on its own full group waits for itself.
- **Add details to your errors.** tick returns the error of a task without changes. It adds the name of the task only to panics and to tasks that never ran.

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

tick needs Go 1.27 and uses only the standard library. It has no release yet, so names can still change.

## Read next

| You want to | Read |
|---|---|
| Combine several parts, or write a service that stops cleanly | [Guide](docs/guide.md) |
| Move from conc | [From conc](docs/from-conc.md) |
| Look up the exact behavior of a function | [Reference](https://pkg.go.dev/github.com/leonardomso/tick), or `go doc -all github.com/leonardomso/tick` |
| Know why tick works as it does | [Design](docs/design.md) |
| Know what a word means here | [Glossary](GLOSSARY.md) |
| Change tick | [AGENTS.md](AGENTS.md) |

[MIT license](LICENSE)
