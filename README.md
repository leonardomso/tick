# tick

tick runs concurrent work in Go. Each task has a type, each group has a limit, and a panic is never hidden.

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

`Run` returns only after all its tasks have ended. The first failure cancels the other tasks.

## Why you need it

The `go` statement starts a goroutine and gives you nothing back. You must then solve these problems yourself:

| Problem with `go` | What tick does |
|---|---|
| The goroutine can continue after its caller has returned | The caller always waits for its tasks |
| A panic in the goroutine stops the whole program | The panic becomes an error, with the name of the task and the stack |
| An error has no way back to the caller | `Wait` returns the result and the error |
| Nothing limits the number of goroutines | You must choose a limit |
| You cannot tell if canceled work had started | The error matches `ErrNotStarted` if the work never ran |

## Choose a package

| Package | Use it to |
|---|---|
| `tick` (this page) | Run tasks that end before their caller returns |
| [`tick/pool`](pool/README.md) | Run tasks that continue after their caller returns, and keep the order for each key |
| [`tick/batch`](batch/README.md) | Join many small calls into a few large calls |
| [`tick/share`](share/README.md) | Join calls for the same key into one call |
| [`tick/guard`](guard/README.md) | Protect a call with a timeout, retries, a hedge, a breaker or a rate limit |
| [`tick/tickotel`](tickotel/README.md) | Send traces and metrics to OpenTelemetry |

## Choose a function

| You have | Use |
|---|---|
| Some tasks, and you need all the results | `tick.Run` |
| Some tasks, and you need all the errors | `tick.RunAll` |
| Tasks with the same type of result, and you do not know how many | `tick.Collect` |
| The same, and each task can fail alone | `tick.CollectAll` |
| One function to call for each item of a slice | `tick.Map` |
| The same, but the function has no result | `tick.ForEach` |
| A function to call for each index, for example to change a slice | `tick.ForEachIndex` |
| One function for each item, and each item can fail alone | `tick.MapAll` |
| A sequence that is very long, slow or endless | `tick.Stream` |
| The same, and you want each result as soon as it is ready, in any order | `tick.StreamUnordered` |
| Different tasks, and you want each result as soon as possible, in order | `tick.StreamTasks` |
| More than one way to get the same answer | `tick.Race` |
| Work to do again and again | `tick.Loop` |
| Work to do at a fixed interval | `tick.Every` |

For one task, call the function directly. If a panic in it must not go further, use `tick.Try`.

### Call a function for each item

```go
lengths, err := tick.Map(context.Background(), 4, "length", []string{"one", "three"},
	func(_ context.Context, s string) (int, error) { return len(s), nil })
```

`Map` runs at most 4 calls at the same time. The results have the same order as the items. The first failure cancels the other calls.

For work that computes, use the limit `tick.PerCPU()`. Use `tick.NoLimit` only if something else limits the number of tasks, such as a short list.

Use `Stream` if the items do not fit in a slice. It reads the next item only when there is room for the result, so it uses a fixed amount of memory.

Use `StreamUnordered` if one slow item must not hold back the results of the others:

```go
for city, err := range tick.StreamUnordered(context.Background(), 2, "ping", slices.Values(cities), ping) {
	if err != nil {
		fmt.Println("failed:", err)
		break
	}
	fmt.Println(city)
}
```

The first failure in time ends this stream. The reader does not get the results that come after it.

To write into your own slice, use the index:

```go
squares := make([]int, 4)
err := tick.ForEachIndex(context.Background(), tick.PerCPU(), "square", len(squares),
	func(_ context.Context, i int) error {
		squares[i] = i * i // each index goes to one call, so this needs no lock
		return nil
	})
```

### Start tasks while you find them

```go
sizes, err := tick.Collect(context.Background(), 4, func(_ context.Context, c *tick.Collector[int]) error {
	for _, url := range append([]string{"/"}, pages["/"]...) {
		c.Go("size", func(context.Context) (int, error) { return len(url), nil })
	}
	return nil
})
```

`Collect` waits for all the tasks. The results have the order of the calls of `Go`. The first failure cancels the others. With `CollectAll`, an error cancels nothing, and each task has its own result or error.

### Use the first answer

```go
answer, err := tick.Race(context.Background(), 2, "replica", slow, fast)
```

`Race` returns the first success and cancels the other tasks. It fails only if all the tasks fail.

### Repeat work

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

`Every` and `Loop` run in a group. They stop when the context ends or when the function returns `ErrStop`. They can also restart the function after a panic: set `RestartPolicy`.

### Find a panic

```go
if p, ok := errors.AsType[*tick.PanicError](err); ok {
	fmt.Println(p.Task, "/", p.Value)
}
```

`p.Stack` has the stack of the panic.

## Rules

- **Watch the context.** Go cannot stop a goroutine from the outside. tick cancels the context and then waits. A task that ignores its context makes its caller wait. After 10 seconds, tick [names that task](docs/guide.md#find-each-stuck-task) in the log.
- **Count the long tasks.** A task holds a slot of its group until it returns. Give the group one slot for each task that runs until the end.
- **Use a new `Run` for nested work.** A task that calls `Go` on its own full group waits for itself.
- **Add details to your errors.** tick returns the error of a task without changes. It adds the name of the task only to panics and to tasks that never ran.

## Benchmarks

The time and the allocations of the same work, with 4 CPUs. Lower is better:

| Work | tick | [conc](https://github.com/sourcegraph/conc) | Plain goroutines |
|---|---|---|---|
| One small task | **135 ns**, 1 | 299 ns, 2 | 246 ns, 1 |
| 8 small tasks | 3.5 us, 14 | 3.4 us, 29 | **1.7 us**, 9 |
| `Map`, 1000 small items | 10 us, 12 | 24 us, 23 | 9 us, 34 |
| `ForEach`, 1000 small items | **8 us**, 11 | 18 us, 20 | |
| `MapAll`, 1000 small items | **17 us**, 14 | 1062 us, 4398 | |
| `Collect`, 1000 small tasks | **195 us**, 2009 | 1057 us, 4391 | |
| `Stream`, 1000 small items | **159 us**, 32 | 502 us, 3041 | 399 us, 53 |
| `StreamTasks`, 1000 small tasks | **208 us**, 1037 | 503 us, 3041 | |

A row without a bold number has no clear winner. conc has no function like `MapAll`, so that row uses its result pool. For groups, the table has the conc pool with a context, as in tick.

- These tasks do almost nothing, so the table shows only the cost of the library. With real work, the difference is small.
- tick is not always the fastest. Plain goroutines win for a few tiny tasks, conc wins for many tasks of about 30 us in a group, and pond wins for pool tasks without a result.
- [docs/benchmarks.md](docs/benchmarks.md) has all the numbers, the cases where tick is slower, and the way to measure.

## Requirements

tick needs Go 1.27 and uses only the standard library. It has no release yet, so names can still change.

## Read next

- `go doc -all github.com/leonardomso/tick`: the exact behavior of each function. It also works for each package above.
- [docs/from-conc.md](docs/from-conc.md): how to **move** from conc.
- [docs/guide.md](docs/guide.md): how to **combine** the parts. Read it before you combine wrappers, handle an error from tick, or write a service that must shut down.
- [GLOSSARY.md](GLOSSARY.md): the **words** of this project.
- [AGENTS.md](AGENTS.md): how to **change** tick.

[MIT license](LICENSE)
