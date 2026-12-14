# Guide: how to combine the parts

The [README](../README.md) of tick and of each package explains one part at a time. This guide is for the moment when you put them together: a service, a client, or an error that you must understand.

- [Put wrappers in the correct order](#put-wrappers-in-the-correct-order): retries, breakers and timeouts around one call.
- [Handle an error](#handle-an-error): what each error tells you, and when you can try again.
- [Find each panic](#find-each-panic) and [each stuck task](#find-each-stuck-task): nothing fails in silence.
- [Know the context of your function](#know-the-context-of-your-function): which values it has, and when it ends.
- [Write a service](#write-a-service): start in order, and stop in order.
- [Choose a limit](#choose-a-limit): for computing and for waiting.
- [Share one limit between several groups](#share-one-limit-between-several-groups): nested work that uses one database.
- [Stop a side task with the main task](#stop-a-side-task-with-the-main-task): a heartbeat that runs only while you work.
- [Get a result or an error for each item](#get-a-result-or-an-error-for-each-item): when some items can fail.

The examples `Example_client` and `Example_service` are in [example_test.go](../example_test.go), and the tests run them.

## Put wrappers in the correct order

From the outside to the inside: **Retry, Breaker, Hedge, RateLimiter, Timeout**, then your call. Use only the wrappers that you need, but keep their order. [guard](../guard/README.md) shows the code.

| Outer | Inner | Reason |
|---|---|---|
| Retry | Breaker | Each attempt asks the breaker. So retries stop when the service is down |
| Breaker | Hedge | All copies of one request count as one result |
| Hedge | RateLimiter | Each copy takes a turn. In the other order, copies go over the quota |
| RateLimiter | Timeout | The wait for a turn does not use the time of the request |

Two more rules:

- Make `RetryIf` return false for `guard.ErrBreakerOpen`. If not, `Retry` uses its attempts on calls that the breaker refuses.
- Create one `Breaker` and one `RateLimiter` for each service, when the program starts. They work only if all requests use the same one.

## Handle an error

One error can match more than one of these tests. Do them in this order:

| Test | Meaning | What to do |
|---|---|---|
| `errors.AsType[*tick.PanicError](err)` | A bug | Log the `Stack`. Do not retry |
| `errors.Is(err, tick.ErrNotStarted)` | The work never ran | Try again if you want. It is safe, also for work with side effects |
| `errors.Is(err, context.Canceled)` or `context.DeadlineExceeded` | The work was cut | Be careful: the work can have had an effect. The error can also have a failure in it, so log it |
| None of these | The task failed | Handle the error of your task. tick did not change it |

**A cancel never hides a failure.** A task is canceled, and then it cannot save its work. It returns `errors.Join(ctx.Err(), err)`, or `fmt.Errorf("%w: %w", err, ctx.Err())`. The error of `Run` then matches both. If a task returns only the error of its context with some words, such as "copy table users: context canceled", `Run` keeps the words of the first one.

**Functions that run several tasks are different.** These are `Run`, `RunAll`, `RunJoin`, `Collect`, `CollectAll`, `MapAll`, `Stream`, `StreamUnordered` and `StreamTasks`. For them, `ErrNotStarted` means that at least one task never ran. Other tasks may have run. Try again only if all the tasks are safe to repeat.

`ErrNotStarted` comes with its reason, and the error matches both. The reason is `tick.ErrClosed`, `pool.ErrFull`, `pool.ErrClosed`, `batch.ErrClosed`, `guard.ErrBreakerOpen`, `share.ErrCycle`, or the error of the context.

## Find each panic

A panic takes one of two ways:

- **In the returned error**, if a caller is certain to read it.
- **To the hook too**, if it is possible that nobody reads the error. `Hook.Panicked` gets it. Without a hook it goes to the log, through `slog`.

The second way is for these panics:

- each panic in a `Pool`, a `Batcher` or a `Share`
- a panic after which a `Loop` or an `Every` continues
- each panic in a task of a [`Scope`](../README.md#open), because its owner can call `Close` much later, or never
- a panic that comes too late for the result of a `Race`, a `Hedge`, a `Stream`, a `StreamUnordered` or a `StreamTasks`

One panic can be reported twice. For example, a pool task waits for a batch, and the batch panics. Then the batch and the pool each report it.

## Find each lost error

A pool sends the mails of your shop. One day each mail fails, and nobody knows, because the code ignores the task that `Go` returns.

tick looks for such tasks. If a task failed, and your program dropped it without a call of `Wait`, `Hook.Lost` gets the error. Without a hook, the log gets it.

| What happened to the task | Report |
|---|---|
| It failed, and nobody read the error | Yes |
| `Go` was called after `Shutdown`, so the task never ran | Yes |
| `Shutdown` had no more time and dropped the task | Yes |
| It panicked | `Hook.Panicked` gets it at once |
| Its own context ended | No, because the caller did that |
| Its own context ended, and it returned another failure too | Yes |
| It came after `Close` or `Drain` of its [`Scope`](../README.md#open) | Yes |
| It failed after a `Drain` of its `Scope` [gave up](#stop-in-time) | Yes, at once |

The garbage collector of Go finds these tasks. So a report can come minutes later, and it does not come if the program ends first. Use it to find a mistake, and not to handle errors. For errors that you expect, write the code in the function of the task.

Only a [`Pool`](../pool/README.md), and a late task of a `Scope`, need this. A `Drain` that gave up is the one case without the garbage collector: the owner can be gone, so tick does not wait. A later `Close` returns the same error. In a group, each error reaches the caller of [`Run`](../README.md#run).

## Find each stuck task

A stuck task is one that ignores its cancel. Go cannot stop it, so its owner waits for it, and your program seems to hang. After 10 seconds tick names the task. Without a hook, the log gets a warning with the name.

```go
ctx := tick.WithHook(context.Background(), &tick.Hook{
	StuckAfter: 20 * time.Millisecond, // 0 means 10 seconds
	Stuck: func(_ context.Context, task tick.TaskInfo) {
		fmt.Println(task.Name, "ignores its cancel")
	},
})
```

Set `StuckAfter` to a longer time if your tasks need it to stop. A value below 0 turns the reports off.

tick reports each stuck task once, and then waits as before. The time starts when the context has ended and the owner waits:

| The owner | It waits for canceled work |
|---|---|
| [`Run`](../README.md#run), [`RunAll`](../README.md#runall), [`RunJoin`](../README.md#runjoin), [`Collect`](../README.md#collect), [`CollectAll`](../README.md#collectall) | After its function has returned |
| [`Scope`](../README.md#open) | During `Close` and `Drain` |
| [`Map`](../README.md#map), [`MapAll`](../README.md#mapall), [`ForEach`](../README.md#foreach), [`ForEachIndex`](../README.md#foreachindex), [`Race`](../README.md#race) | During the whole call |
| [`Stream`](../README.md#stream), [`StreamUnordered`](../README.md#streamunordered), [`StreamTasks`](../README.md#streamtasks) | When the reader asks for the next result, or has left the loop |
| [`Hedge`](../guard/README.md#hedge) | When a copy ends, or when the next copy would have started |
| [`Share`](../share/README.md) | When the last caller has left |
| [`Pool`](../pool/README.md), [`Batcher`](../batch/README.md) | When the context of `Shutdown` has ended |

To find the cause, remember these rules:

- **Nested work gives several reports.** Each owner names its own task. If `sync` waits for a group with the task `fetch`, you see both names. The cause is the innermost one.
- **The producer of a stream can be stuck too.** Its report has the name of the stream. For `StreamTasks`, the name is `StreamTasks`.
- **No report names the function of `Run`.** If it waits for a task with `Wait`, it can wait for a stuck task. Use `WaitContext(ctx)` there.
- **`Timeout` has no report.** Only the group around it reports its own task, after a cancel.

## Know the context of your function

| Your function runs in | Its context |
|---|---|
| [`Run`](../README.md#run), [`RunJoin`](../README.md#runjoin), [`Collect`](../README.md#collect), [`CollectAll`](../README.md#collectall), [`Map`](../README.md#map), [`ForEach`](../README.md#foreach), [`ForEachIndex`](../README.md#foreachindex), [`MapAll`](../README.md#mapall), [`Stream`](../README.md#stream), [`StreamUnordered`](../README.md#streamunordered), [`StreamTasks`](../README.md#streamtasks), [`Race`](../README.md#race), [`Loop`](../README.md#loop), [`Every`](../README.md#every), [`Try`](../README.md#try), a wrapper | Comes from yours. It ends when yours ends, and has your values |
| [`Pool`](../pool/README.md) | The same. For work that must continue after the request, pass `context.WithoutCancel(ctx)` |
| [`Batcher`](../batch/README.md), [`Share`](../share/README.md) | A new one, without your values. One call serves several callers. It has only the `Hook` of the first caller. With `FirstCaller` as the `Values` of their `Policy`, it has all the values of that caller |
| [`Scope`](../README.md#open) | Comes from that of `Open`, and not from that of the caller of `Go` |
| [`Group.Cleanup`](../README.md#run) | Has your values, but never ends. Set a timeout inside |

In a `Batcher` or a `Share`, put the data that your function needs into the item or the key.

## Write a service

`Example_service` is a complete service: an HTTP server, a pool, a batcher and a repeated task. It follows these steps:

1. **Start one `Run` for the life of the service.** Give it a context that ends on a signal.
2. **Set the limit.** Count the tasks that run until the end, and give each one a slot. With too few slots, `Go` waits until the shutdown.
3. **Create each `Pool` and `Batcher` before the code that uses it.** Register its `Shutdown` with `Group.Cleanup` immediately. Cleanups run in reverse order, so each part stops before the parts that it uses.
4. **Give each `Shutdown` its own timeout.** They run one after the other. The sum must be less than the time that your platform gives you to stop.
5. **Set `BaseContext` of the HTTP server** to `context.WithoutCancel(ctx)`. Requests then have the hook, and they can finish during the shutdown.
6. **Start a new `Run` for each piece of work.** The group of the service keeps each `Group.Cleanup`, and each error of a `RunAll`, until the service ends. With one for each request, the memory grows without end.

The service is correct when you send the signal and `Run` returns nil within that time.

## Stop in time

Your program gets a signal, and 30 seconds later the platform kills it. Everything that has an owner must end before that. Some tasks do not obey, and some must not be canceled.

| What must end | It may take as long as it needs | It must return in time |
|---|---|---|
| A [`Scope`](../README.md#open) with tasks that end by themselves | `Close` | `Drain` |
| A `Scope` with loops | `Cancel`, and then `Close` | `Cancel`, and then `Drain` |
| A [`Pool`](../pool/README.md) | `Shutdown` | [`Drain`](../pool/README.md#stop-without-a-cancel) |

- **`Close` and `Shutdown` leave no goroutine behind.** When their context ends, they cancel the tasks. Then they wait for each one, also for one that ignores the cancel.
- **`Drain` leaves the tasks that still run.** It cancels nothing, and returns an error when its context ends. Log that error and let the program end.
- **A `Drain` can come first, and a `Close` later.** For example, give the tasks ten seconds to finish, and then cancel them. `Close` then waits, runs the cleanups and returns the final error.

Do not use `Drain` only because it is faster. The end of the program cuts the tasks that it leaves, and no cleanup of their scope runs.

## Choose a limit

| The tasks | The limit |
|---|---|
| Compute | `tick.PerCPU()`. More tasks than CPUs only wait for each other |
| Wait for a service or a disk | A number that the other side can handle. It can be far above the number of CPUs |
| Are few, or something else limits them | `tick.NoLimit`. Each running task has a goroutine, so do not use it for a list of any length |

The three streams panic with `NoLimit`. Their limit also bounds the results that wait for the reader.

## Share one limit between several groups

You count the orders of each country, and for each country you count the orders of each city. Both levels run at the same time. Your database accepts three queries at once.

A limit belongs to one call. With a limit of 3 on both levels, nine queries can run at the same time. So give the limit to the thing that has it. Create one [`Pool`](../pool/README.md) for the database, and send each query through it:

```go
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
```

The groups need no limit of their own, because the pool has it. The results still have the order of the items.

Follow two rules:

- **Send only the innermost call through the pool.** A task of a pool that waits for another task of the same pool can wait without end.
- **Use `NoLimit` only if the lists are short.** Each item has a goroutine that waits for the pool.

## Stop a side task with the main task

You write a long report, and you hold a lock while you work. A second task must renew the lock each second. When the report is complete, the second task must stop.

A `Run` waits for all its tasks, and the second task never ends by itself. So cancel the context when the main task is done:

```go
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
```

- **The main task succeeds**: `stop` ends the side task, and `Run` returns the report without an error.
- **The main task fails**: `Run` cancels the side task and returns the error. Do not call `stop` before you return an error.
- **The side task fails**: `Run` cancels the main task and returns the error. So you do not work without the lock.

[`Every`](../README.md#every) and [`Loop`](../README.md#loop) end without an error after a cancel. If you start the side task with `g.Go`, return nil when its context ends.

## Get a result or an error for each item

[`Map`](../README.md#map) stops at the first failure. [`MapAll`](../README.md#mapall) continues, and returns one `Result` for each item:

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

`err` has all the errors. A panic still cancels the other items, because it is a bug.

If you do not know the number of tasks at the start, use [`CollectAll`](../README.md#collectall). It returns one `Result` for each call of `Go`, also if its function fails.

In a `Batcher`, one error fails all the callers of the batch. To fail one item, put an error field in the result type.
