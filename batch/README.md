# batch

Package `batch` joins many small calls into a few large calls. Each caller still gets its own result, and does not know about the others.

## At a glance

- Use [`batch.New`](#example) once for each kind of call, when the program starts.
- Use [`Do`](#example) in each caller, as if it made the call alone.
- Use [`batch.Policy`](#settings) to choose between fewer calls and a shorter wait.
- Return [an error for each item](#fail-only-one-item) if one bad item must not fail the others.
- Use [`WaitForAnswer`](#what-happens-when-a-caller-leaves) if a caller must always know what happened to its item.
- Use [`Values`](#keep-the-trace-of-a-request) if the trace of a request must show its batch.
- Use [`Shutdown`](#shut-down) when your program stops, so that no item is lost.

## Why you need it

500 visitors open a page in the same second, and each visit writes one row. That is 500 trips to the database, and most of the time goes into the trips. The database can also write 500 rows in one statement. But each request knows only its own row.

To join them by hand, you must collect the rows, start the write at the correct time, and give each request its own answer. A `Batcher` does this for you. In [our benchmark](../docs/benchmarks.md#pool-and-batcher), 200 callers with a trip of about 1 millisecond were about 95 times faster.

## When to use it

Use it if both of these are true:

- Many callers make the same kind of call at the same time.
- The service has one call that handles many items, such as a bulk insert.

| You have | Use |
|---|---|
| All the items already, in one slice | One bulk call, without a batcher |
| Many callers that want the same item | [`share`](../share/README.md) |
| A service without a bulk call | [`tick.Map`](../README.md#map) or [`pool`](../pool/README.md) |

## Example

```go
// Your function writes all the names in one call.
saveUsers := func(_ context.Context, names []string) ([]int, error) {
	ids := make([]int, len(names))
	for i, name := range names {
		ids[i] = len(name)
	}
	return ids, nil // one result for each name, in the same order
}

// When the program starts:
batcher := batch.New("save-users", saveUsers, batch.Policy{
	MaxSize: 500,
	MaxWait: 2 * time.Millisecond,
	Limit:   4,
})

// In each request:
id, err := batcher.Do(ctx, "Ada")
fmt.Println(id, err)

// When the program stops:
stopCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
defer cancel()
err = batcher.Shutdown(stopCtx)
```

The first argument of `New` is the name of the batcher. You see it in panics, in the hook and in the log.

`Do` waits for the batch and returns the result of its own item. Your function must return one result for each item, in the same order.

Reference: [`batch.New`](https://pkg.go.dev/github.com/leonardomso/tick/batch#New), [`batch.Batcher`](https://pkg.go.dev/github.com/leonardomso/tick/batch#Batcher), [`Batcher.Do`](https://pkg.go.dev/github.com/leonardomso/tick/batch#Batcher.Do)

## Fail only one item

Three callers each save a row, and one row is bad. If your function returns an error, all three callers get it. To fail only the bad row, put an error in the result type:

```go
type saved struct {
	ID  int
	Err error
}

saveUsers := func(_ context.Context, names []string) ([]saved, error) {
	results := make([]saved, len(names))
	for i, name := range names {
		if name == "" {
			results[i].Err = errors.New("the name is empty")
			continue
		}
		results[i].ID = len(name)
	}
	return results, nil
}
```

Each caller then checks the error of `Do`, and after that the `Err` of its result.

## Settings

| Setting | Meaning | How to choose |
|---|---|---|
| `MaxSize` | The largest number of items in one batch | The limit of your service. Minimum 1 |
| `MaxWait` | How long the first item waits for other items | The delay that a caller can accept, for example 2 ms. 0 starts the batch as soon as the limit allows |
| `Limit` | The number of batches that run at the same time | What the service can handle. Minimum 1 |
| `WaitForAnswer` | `Do` waits for a batch that has started, also if its context ends | true if a caller must know [what happened to its item](#what-happens-when-a-caller-leaves) |
| `Values` | The values of the context of a batch | `NoValues`, the default, or [`FirstCaller`](#keep-the-trace-of-a-request) |

A batch starts when it has `MaxSize` items, or when `MaxWait` has passed. If all batches of the limit are running, the next batch waits and collects more items.

`New` panics if a setting is below its minimum, or if the function is nil. It also panics if `MaxWait` has no unit, such as 10 instead of `10*time.Millisecond`.

Reference: [`batch.Policy`](https://pkg.go.dev/github.com/leonardomso/tick/batch#Policy)

## Errors

- **An error of your function** goes to each caller of the batch. See [how to fail only one item](#fail-only-one-item).
- **A panic of your function** goes to each caller too, as a [`tick.PanicError`](https://pkg.go.dev/github.com/leonardomso/tick#PanicError). It is also reported, through `tick.Hook` or the log.
- **A wrong number of results** is an error for each caller. Its text has both numbers.
- **[`batch.ErrClosed`](https://pkg.go.dev/github.com/leonardomso/tick/batch#ErrClosed)**: the batcher is shut down, or `Shutdown` had to cancel the batch.
- **[`tick.ErrNotStarted`](https://pkg.go.dev/github.com/leonardomso/tick#ErrNotStarted)**: the item was not in any call, so it is safe to try again.

## What happens when a caller leaves

Each caller passes its own context to `Do`. What happens at its end depends on the batch:

| The batch | `Do` | The item |
|---|---|---|
| Has not started | Returns an error that matches `ErrNotStarted` | Is removed, so it has no effect |
| Is running | Returns at once, with the error of the context | Stays in the batch, because other callers need it. It can still have an effect |

In the second case, the caller does not know if its row was saved. To be certain, set `WaitForAnswer`. `Do` then waits for the batch, and returns the result of the item:

```go
batcher := batch.New("save-users", saveUsers, batch.Policy{
	MaxSize:       500,
	MaxWait:       2 * time.Millisecond,
	Limit:         4,
	WaitForAnswer: true,
	Values:        batch.FirstCaller,
})
```

- An error that matches `ErrNotStarted` means that the item had no effect. Each other error is that of the batch.
- A caller can now wait longer than its deadline. So set a timeout in your function.

## Keep the trace of a request

One request is slow, and you open its trace. The write is not in it, because a batch belongs to many requests and has no values of them.

Set `Values` to `batch.FirstCaller`. The batch then has the values of the first caller that still waits when it starts, such as its trace. It does not have the deadline or the cancel of that caller.

| `Values` | The context of a batch has |
|---|---|
| [`NoValues`](https://pkg.go.dev/github.com/leonardomso/tick/batch#NoValues) | Only the hook of the first caller. This is the default |
| [`FirstCaller`](https://pkg.go.dev/github.com/leonardomso/tick/batch#FirstCaller) | All the values of the first caller |

Use these values only for logs and traces. The batch also has the items of other callers. If your function reads the tenant from the context, it uses the tenant of one caller for all of them.

Reference: [`batch.Values`](https://pkg.go.dev/github.com/leonardomso/tick/batch#Values)

## Shut down

Your program stops while 50 rows wait for their batch. `Shutdown` refuses new items with `ErrClosed`, writes the 50 rows at once, and then returns. Call it when no more work will come. The [example](#example) shows the code.

Give it a context with a timeout. If the timeout ends first, `Shutdown` cancels the running batches and drops the others. It still waits for the running ones, so your function must watch its context.

| What happened after the cancel | `Shutdown` returns |
|---|---|
| Each batch returned without an error, and no batch waited | nil |
| A batch failed, or a batch that waited was dropped | An error |

You can call `Shutdown` again. Each call returns an error if work was lost. If a batch ignores the cancel, the hook or the log gets the name of the batcher. The [guide](../docs/guide.md#find-each-stuck-task) explains these reports.

Reference: [`Batcher.Shutdown`](https://pkg.go.dev/github.com/leonardomso/tick/batch#Batcher.Shutdown)

## Rules

- **Put all the data in the item.** The context of a batch has no values from its callers, or only those of the first one. If the function needs a tenant or a user, add it to the item.
- **Return a new slice of results from each call.** The callers read it after your function has returned. If the next call writes to the same slice, a caller can get a wrong result.
- **Keep `Shutdown` out of your batch function**, because it would wait for itself.

## Read next

- [Reference](https://pkg.go.dev/github.com/leonardomso/tick/batch): the exact behavior of each name.
- [Guide](../docs/guide.md): a service that uses a batcher and shuts down in the correct order.
