# pool

Package `pool` runs tasks that continue after their caller returns. It has a fixed number of workers and a queue with a limit.

## Why you need it

An HTTP handler must answer quickly, but it also has slow work to do, such as a callback. If the handler starts a goroutine for that work, three things can go wrong:

- Many requests start many goroutines, and the program runs out of memory.
- A panic in one goroutine stops the program.
- The program stops while the work still runs, and the work is lost.

A pool limits the goroutines, reports each panic, and finishes the accepted work before the program stops.

## When to use it

| You have | Use |
|---|---|
| Work that continues after the request ends | `pool` |
| Work that ends before its caller returns | [`tick.Run`](../README.md) |
| Many small writes that can go together | [`batch`](../batch/README.md) |
| Work that must survive a crash or a restart | A queue on disk or in a database. A pool keeps its tasks in memory |

## Example

```go
workers := pool.New("callbacks", pool.Workers(8), pool.Queue(1000))

task := workers.Go(context.Background(), func(context.Context) (string, error) { return "sent", nil })
fmt.Println(task.Wait())

ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
fmt.Println(workers.Shutdown(ctx))
```

You can ignore the task that `Go` returns. Call `Wait` only if you need the result.

## Refuse work when the pool is full

`Go` waits for room in the queue. `TryGo` does not wait: it returns `ErrFull`. Use `TryGo` in a request handler, so that the client gets a fast answer.

```go
_, err := workers.TryGo(context.Background(), send)
if errors.Is(err, pool.ErrFull) {
	fmt.Println("busy, try again later")
}
```

## Keep the order of each key

Tasks of a pool run at the same time, so a later one can end first. That is wrong for the events of one order, or for the writes to one file. Give such tasks the same key with `GoKey`. They then run one after another, in the order of the queue.

```go
for _, event := range []string{"created", "paid", "sent"} {
	workers.GoKey(context.Background(), "order 7", func(context.Context) (string, error) {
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
- **Do not wait for a later task of the same key inside a task.** The later task waits for the first one to end, so both wait without end.

All keys share the one queue. If one key gets more work than it can do, its tasks fill the queue. Other tasks then still run if a worker is free, but they cannot wait in the queue.

## Settings

| Setting | Meaning | How to choose |
|---|---|---|
| `Workers` | The number of tasks that run at the same time | What the service behind the tasks can handle. Minimum 1 |
| `Queue` | The number of tasks that can wait | The largest burst that you want to accept. Minimum 0 |

A large queue hides a slow service: callers get no error, but their work waits longer.

## Choose the context of a task

The context covers the wait for room, the time in the queue, and the run. If it ends, the task is canceled.

In a request handler, pass `context.WithoutCancel(r.Context())`. The task then keeps the values of the request, but it does not end with the request.

## Errors

| Error | Meaning |
|---|---|
| `ErrFull` | `TryGo` found no room |
| `ErrClosed` | `Shutdown` was called before the task, or `Shutdown` had to cancel the task |
| `tick.ErrNotStarted` | The task never ran, so it is safe to try again |

If you ignore the task, nobody reads its error. Handle the error inside the function. A panic is always reported, through `tick.Hook` or the log.

## Shut down

Call `Shutdown` once, when no more work will come. It refuses new tasks and finishes the tasks in the queue.

Give it a context with a timeout. If the timeout ends first, `Shutdown` cancels the running tasks and drops the tasks in the queue. It still waits for the running tasks, so they must watch their context. If a task ignores the cancel, the hook or the log gets the name of the pool after 10 seconds. The [guide](../docs/guide.md#find-each-stuck-task) explains these reports.

| What happened after the cancel | `Shutdown` returns |
|---|---|
| Each task returned without an error, and the queue was empty | nil |
| A task failed, or a task in the queue was dropped | An error |

A task must not call `Shutdown` of its own pool, because it would wait for itself.

## See the load

`Stats` returns the number of tasks that run, wait, completed and failed. Send these numbers to your metrics. If `Queued` stays high, add workers or accept less work.

## Read next

- `go doc -all github.com/leonardomso/tick/pool`: the exact behavior.
- [Guide](../docs/guide.md): a service that uses a pool and shuts down in the correct order.
