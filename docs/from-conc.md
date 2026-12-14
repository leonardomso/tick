# Move from conc to tick

This page is for a program that uses [conc](https://github.com/sourcegraph/conc). It shows the tick code for each feature of conc. [benchmarks.md](benchmarks.md) compares the speed.

## Why move

- A task gets a context, and tick waits for it. conc can start tasks after a cancel.
- A panic is an error with the name of the task. In conc, `Wait` raises it again, so one panic in a background task can stop the program.
- tick also has background pools, batches, retries, rate limits and traces.

Stay with conc if your tasks cannot fail, need no context, and are very short. `conc.WaitGroup` is faster there.

## Find the tick function

| conc | tick |
|---|---|
| `conc.WaitGroup` | [`Run`](../README.md#run), with `NoLimit` |
| `pool.New()` | [`Run`](../README.md#run) |
| `pool.New().WithErrors()`, `.WithContext(ctx)` | [`RunAll`](../README.md#runall) |
| `.WithCancelOnError()` | [`RunJoin`](../README.md#runjoin), which also returns every error |
| `.WithFailFast()` | [`Run`](../README.md#run) |
| A pool in a field of a struct | [`Open`](../README.md#open), or [`pool`](../pool/README.md) if the tasks do not depend on each other |
| `Wait` of that pool | [`Close`](../README.md#open), or [`Drain`](../README.md#stop-a-scope-in-time) if the program must stop in time. `Wait` has no timeout |
| `.WithMaxGoroutines(n)` | The limit, which each function has |
| `pool.NewWithResults[T]()` | [`CollectAll`](../README.md#collectall) |
| The same, with `.WithFailFast()` | [`Collect`](../README.md#collect) |
| `.WithCollectErrored()` | [`CollectAll`](../README.md#collectall), which keeps the value next to the error |
| `iter.ForEach` | [`ForEach`](../README.md#foreach), or [`ForEachIndex`](../README.md#foreachindex) to change the items |
| `iter.ForEachIdx` | [`ForEachIndex`](../README.md#foreachindex) |
| `iter.Map` | [`Map`](../README.md#map) |
| `iter.MapErr` | [`MapAll`](../README.md#mapall) |
| `stream.New()` | [`StreamTasks`](../README.md#streamtasks), or [`Stream`](../README.md#stream) if all the tasks use one function |
| `panics.Try` | [`Try`](../README.md#try) |
| `panics.Catcher` | Not needed: each task returns its own panic |

## What is different

| Topic | conc | tick |
|---|---|---|
| Limit | Optional | Required. Use `PerCPU()` for work of the CPU, and `NoLimit` for no limit |
| Function of a task | Several forms | Always `func(context.Context) (T, error)` |
| Name of a task | None | Required. It appears in panics and traces |
| Panic | Raised again in `Wait` | A `PanicError` in the returned error |
| After a cancel | A task can still start | No task starts. The error matches `ErrNotStarted` |
| Items of `ForEach` and `Map` | Pointers to the items | Copies of the items |

**Check each error.** In conc, a panic cannot be missed. In tick, it is in the error. A linter such as `errcheck` finds the errors that you ignore.

## Examples

In each pair, the first block uses conc and the second one uses tick.

### Wait for tasks without a result

```go
var wg conc.WaitGroup
wg.Go(load)
wg.Wait()
```

```go
loadTask := func(context.Context) (tick.None, error) {
	load()
	return tick.None{}, nil
}

loadAll := func(_ context.Context, g *tick.Group) (tick.None, error) {
	g.Go("load", loadTask)
	return tick.None{}, nil
}

_, err := tick.Run(ctx, tick.NoLimit, loadAll)
```

### Stop at the first failure

```go
p := cpool.NewWithResults[int]().
	WithContext(ctx).
	WithMaxGoroutines(4).
	WithFailFast()

for _, file := range files {
	p.Go(func(ctx context.Context) (int, error) {
		return length(ctx, file)
	})
}

fmt.Println(p.Wait())
```

```go
measureFiles := func(_ context.Context, c *tick.Collector[int]) error {
	for _, file := range files {
		c.Go("length", func(ctx context.Context) (int, error) {
			return length(ctx, file)
		})
	}
	return nil
}

sizes, err := tick.Collect(ctx, 4, measureFiles)
```

### Keep the results that succeeded

```go
p := cpool.NewWithResults[int]().
	WithContext(ctx).
	WithMaxGoroutines(4)

for _, file := range files {
	p.Go(func(ctx context.Context) (int, error) {
		return length(ctx, file)
	})
}

fmt.Println(p.Wait())
```

```go
measureFiles := func(_ context.Context, c *tick.Collector[int]) error {
	for _, file := range files {
		c.Go("length", func(ctx context.Context) (int, error) {
			return length(ctx, file)
		})
	}
	return nil
}

results, err := tick.CollectAll(ctx, 4, measureFiles)

for i, result := range results {
	if result.Err == nil {
		fmt.Println(files[i], result.Value)
	}
}
fmt.Println(err)
```

`results` has one `Result` for each task, in the order of the calls of `Go`. conc leaves out the tasks that failed, so you cannot see which ones they were.

**Check your results with conc.** It also loses the results after the last task that failed ([#156](https://github.com/sourcegraph/conc/issues/156)). Here it returns `[1]`, and not `[1 3]`.

### Change the items of a slice

```go
iter.ForEach(numbers, func(n *int) {
	*n *= 2
})
```

```go
double := func(_ context.Context, i int) error {
	numbers[i] *= 2
	return nil
}

err := tick.ForEachIndex(ctx, tick.PerCPU(), "double", len(numbers), double)
```

Each index goes to one call. So two calls never write to the same item.

### Use results in order

```go
s := cstream.New().WithMaxGoroutines(4)

for _, file := range files {
	s.Go(func() cstream.Callback {
		n, err := length(ctx, file)
		return func() {
			fmt.Println(n, err)
		}
	})
}

s.Wait()
```

```go
measureFiles := func(_ context.Context, s *tick.Pusher[int]) error {
	for _, file := range files {
		s.Go("length", func(ctx context.Context) (int, error) {
			return length(ctx, file)
		})
	}
	return nil
}

for n, err := range tick.StreamTasks(ctx, 4, measureFiles) {
	fmt.Println(n, err)
}
```

The loop body replaces the callback. It runs on your goroutine, and you can leave the loop at any time.

### Raise a panic again

If your program must stop after a panic, as with conc, raise the error:

```go
if p, ok := errors.AsType[*tick.PanicError](err); ok {
	panic(p)
}
```

## Move a program

1. Replace one pool or stream at a time. Both libraries can be in the same program.
2. Give each task a name and each group a limit.
3. Use the context that the task gets, and not the one from outside.
4. Read every returned error.
5. Run the tests with `-race`. The move is complete when nothing imports conc.
