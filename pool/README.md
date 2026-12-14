# pool

Package `pool` is a worker pool for work that continues after your function returns, such as a callback after an HTTP request. It has a limited number of workers and a queue with a limit.

## At a glance

- Use [`Go`](#example) if the caller can wait for a place in the queue.
- Use [`TryGo`](#refuse-work-when-the-pool-is-full) if the caller must get an answer at once, such as a request handler.
- Use [`GoKey`](#keep-the-order-of-each-key) if tasks that belong together must run in order.
- Use [`TryGoKey`](#keep-the-order-of-each-key) if you need both.
- Use [`Shutdown`](#shut-down) when your program stops, so that no accepted work is lost.
- Use [`Drain`](#stop-without-a-cancel) if no task must ever be canceled, such as a payment.
- Use [`Stats`](#see-the-load) to see if the pool has too much work.

## Why you need it

A customer places an order. You save it, and you must also tell another system. That system is slow, and the customer should not wait for it. So you write `go sendCallback(order)`, and it works. Until one of these days:

- **A busy day.** 50,000 orders start 50,000 goroutines, and the program runs out of memory.
- **A bad order.** One callback panics, and the whole program stops.
- **A new release.** The program stops while 200 callbacks still run. They are lost, and nobody knows.

A pool limits the goroutines, reports each panic, and finishes the accepted work before the program stops.

## When to use it

| You have | Use |
|---|---|
| Work that continues after the request ends | `pool` |
| Work that ends before its caller returns | [`tick.Run`](../README.md#run) |
| Many small writes that can go together | [`batch`](../batch/README.md) |
| Work that must survive a crash or a restart | A queue on disk or in a database. A pool keeps its tasks in memory |

## Example

```go
// When the program starts:
workers := pool.New("callbacks", pool.Policy{
	Workers: 8,
	Queue:   1000,
})

// In a request:
task := workers.Go(ctx, sendCallback)
answer, err := task.Wait() // only if you need the result
fmt.Println(answer, err)

// When the program stops:
stopCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
defer cancel()
err = workers.Shutdown(stopCtx)
```

The first argument of `New` is the name of the pool. You see it in panics, in the hook and in the log.

You can ignore the task that `Go` returns. Call `Wait` only if you need the result.

Reference: [`pool.New`](https://pkg.go.dev/github.com/leonardomso/tick/pool#New), [`pool.Pool`](https://pkg.go.dev/github.com/leonardomso/tick/pool#Pool), [`Pool.Go`](https://pkg.go.dev/github.com/leonardomso/tick/pool#Pool.Go)

## Refuse work when the pool is full

The queue is full. `Go` waits for room, and so does the customer behind it. It is better to say "busy, try again later" at once. `TryGo` does that: it never waits, and returns `ErrFull`.

```go
_, err := workers.TryGo(ctx, sendCallback)
if errors.Is(err, pool.ErrFull) {
	fmt.Println("busy, try again later")
}
```

`TryGo` returns an error only if the pool did not accept the task. The error of the task itself is in the task.

Leave some room in the queue if you use `TryGo`. After each task, a worker needs a moment until it is free. With a `Queue` of 0, `TryGo` can fail in that moment.

Reference: [`Pool.TryGo`](https://pkg.go.dev/github.com/leonardomso/tick/pool#Pool.TryGo), [`pool.ErrFull`](https://pkg.go.dev/github.com/leonardomso/tick/pool#ErrFull)

## Keep the order of each key

An order is created, paid and sent. Each event is a task, and tasks run at the same time. So the customer can read "sent" before "paid". Give such tasks the same key with `GoKey`. They then run one after another, in the order of the queue. Other orders do not wait for them.

```go
events := []string{"created", "paid", "sent"}
for _, event := range events {
	workers.GoKey(ctx, "order 7", func(context.Context) (string, error) {
		fmt.Println(event)
		return event, nil
	})
}
```

| You have | Use |
|---|---|
| Tasks that do not depend on each other | `Go` |
| Events of one customer, order or file, in order | `GoKey`, with the identifier as the key |
| The same, but the caller must not wait | `TryGoKey` |
| A later task that needs the result of an earlier one | One task that does both steps |

- **Other keys do not wait.** A task that waits for its key takes a place in the queue, but no worker.
- **A failure stops only its own task.** The next task of the key still runs, also after a panic or a cancel.
- **Keys are cheap.** The pool forgets a key after its last task. So you can use millions of them.
- **Two keys are equal if their types and values are equal.** Give each kind of key its own type, such as `type customerID int`. Then customer 7 and order 7 do not wait for each other.
- **Use simple keys, such as a string or a number.** `GoKey` panics for a key that Go cannot compare, such as an interface with a slice in it.
- **Do not wait for a later task of the same key inside a task.** The later task waits for the first one to end, so both wait without end.

All keys share the one queue. If one key gets more work than it can do, its tasks fill the queue. Other tasks then still run if a worker is free, but they cannot wait in the queue.

Reference: [`Pool.GoKey`](https://pkg.go.dev/github.com/leonardomso/tick/pool#Pool.GoKey), [`Pool.TryGoKey`](https://pkg.go.dev/github.com/leonardomso/tick/pool#Pool.TryGoKey)

## Settings

| Setting | Meaning | How to choose |
|---|---|---|
| `Workers` | The number of tasks that run at the same time | What the service behind the tasks can handle. Minimum 1 |
| `Queue` | The number of tasks that can wait | The largest burst that you want to accept. Minimum 0 |

Something else may already limit the tasks, such as the number of connections. Then write `Workers: int(tick.NoLimit)`. Each task runs at once, and nothing waits in the queue. The pool still owns the tasks, reports their panics and waits for them.

A large queue hides a slow service: callers get no error, but their work waits longer. It costs no memory while it is empty.

A worker costs nothing while it has no work. It gets a goroutine with its first task, and the goroutine ends after one or two seconds without work.

`New` panics if a setting is below its minimum.

A task must not wait for another task of its own pool. If all workers wait in this way, no worker is free for the other tasks, and nothing continues. Use a second pool for them, or a [`tick.Run`](../README.md#run) inside the task.

Reference: [`pool.Policy`](https://pkg.go.dev/github.com/leonardomso/tick/pool#Policy)

## Choose the context of a task

The context of a request ends when the request ends. If you give it to a task, the task is canceled at that moment, which is easy to miss.

So in a request handler, pass `context.WithoutCancel(r.Context())`. The task then keeps the values of the request, but it does not end with the request:

```go
saveVisit := func(ctx context.Context) (tick.None, error) {
	return writer.Do(ctx, r.URL.Path)
}

// The task must not end with the request.
taskCtx := context.WithoutCancel(r.Context())
_, err := jobs.TryGo(taskCtx, saveVisit)
if err != nil {
	http.Error(w, "busy", http.StatusServiceUnavailable)
}
```

The context covers the wait for room, the time in the queue, and the run. If it ends before the run, the task never runs. It leaves the queue at once, so another task can have its place.

## Errors

| Error | Meaning |
|---|---|
| [`ErrFull`](https://pkg.go.dev/github.com/leonardomso/tick/pool#ErrFull) | `TryGo` or `TryGoKey` found no room |
| [`ErrClosed`](https://pkg.go.dev/github.com/leonardomso/tick/pool#ErrClosed) | `Shutdown` or `Drain` was called before the task, or `Shutdown` had to cancel the task |
| [`tick.ErrNotStarted`](https://pkg.go.dev/github.com/leonardomso/tick#ErrNotStarted) | The task never ran, so it is safe to try again |

If you ignore the task, handle its error inside the function. A panic is always reported, through `tick.Hook` or the log.

Do you forget that? Then tick reports the [lost error](../docs/guide.md#find-each-lost-error) too. But this report comes late, and not at all if the program ends first.

## Shut down

You release a new version, and the old program must stop. 200 callbacks still wait in its queue. `Shutdown` refuses new tasks, finishes the 200, and then returns. Call it when no more work will come. The [example](#example) shows the code.

Give it a context with a timeout. If the timeout ends first, `Shutdown` cancels the running tasks and drops the tasks in the queue. It still waits for the running tasks, so they must watch their context. If a task ignores the cancel, the hook or the log gets the name of the pool after 10 seconds. The [guide](../docs/guide.md#find-each-stuck-task) explains these reports.

| What happened after the cancel | `Shutdown` returns |
|---|---|
| Each task returned without an error, and the queue was empty | nil |
| A task failed, or a task in the queue was dropped | An error |

You can call `Shutdown` again, for example from two places. Each call waits for the end, and each one returns an error if work was lost.

A task must not call `Shutdown` of its own pool, because it would wait for itself.

Reference: [`Pool.Shutdown`](https://pkg.go.dev/github.com/leonardomso/tick/pool#Pool.Shutdown)

### Stop without a cancel

A task sends a payment. If `Shutdown` cancels it, you do not know if the money moved. `Drain` waits as `Shutdown` does, but it cancels nothing. If its context ends first, it returns an error, and the tasks go on:

```go
stopCtx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
defer cancel()
err := payments.Drain(stopCtx)
if errors.Is(err, context.DeadlineExceeded) {
	fmt.Println("some payments still run")
}
```

| When the context ends | `Shutdown` | `Drain` |
|---|---|---|
| Tasks that run | Are canceled, and it waits for them | Go on |
| Tasks in the queue | Are dropped | Go on |
| Returns | When all tasks have ended | At once, with the numbers of both |

After `Drain` has returned an error, the pool still has its goroutines. Call `Drain` again to wait longer, or `Shutdown` to cancel. If you do neither, the end of the program cuts the tasks.

- **Make a new context with a timeout for `Drain`.** The context of a signal has already ended, and `Drain` would return at once.
- **Pass `context.WithoutCancel(ctx)` to `Go`** if the task must not end with its caller. `Drain` does not cancel a task, but the context that you gave to `Go` does.
- **Log the error.** It is the only sign that tasks were cut when the program ended.
- **Call `Shutdown` after it only if the tasks obey their cancel.** If not, `Shutdown` waits without end.

[Stop a program in time](../docs/shutdown.md) shows how to stop a pool together with other parts.

Reference: [`Pool.Drain`](https://pkg.go.dev/github.com/leonardomso/tick/pool#Pool.Drain)

## See the load

Your callbacks arrive late. Is the pool too small, or is the other system slow? `Stats` shows how much work the pool has:

```go
stats := workers.Stats()
fmt.Println("waiting:", stats.Queued)
fmt.Println("failed:", stats.Failed)
```

| Field | Tasks that |
|---|---|
| `Running` | Run now |
| `Queued` | Wait in the queue, also those that wait for their key |
| `Completed` | Ran and returned no error |
| `Failed` | Ran and returned an error, panicked, or called `runtime.Goexit` |
| `Accepted` | The pool has accepted so far. Each of them is in one of the other fields, but not in `Refused` |
| `Dropped` | Were accepted and never ran. Their context ended in the queue, or `Shutdown` dropped them |
| `Refused` | Were not accepted, because the pool was full or shut down, or their context ended first |

Send these numbers to your metrics. If `Queued` stays high, add workers or accept less work. While the pool is busy, the numbers can differ a little from each other. If `Refused` grows, your callers lose work.

Reference: [`Pool.Stats`](https://pkg.go.dev/github.com/leonardomso/tick/pool#Pool.Stats), [`pool.Stats`](https://pkg.go.dev/github.com/leonardomso/tick/pool#Stats)

## Read next

- [Reference](https://pkg.go.dev/github.com/leonardomso/tick/pool): the exact behavior of each name.
- [Guide](../docs/guide.md): a service that uses a pool and shuts down in the correct order.
