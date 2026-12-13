# batch

Package `batch` joins many small calls into a few large calls. Each caller still gets its own result.

## Why you need it

Suppose that 500 requests each write one row to a database. That is 500 round trips. One statement with 500 rows is one round trip, and it is much faster.

To do this by hand, you must collect the rows and start the write at the correct time. You must also give each caller its own result. A `Batcher` does all this for you. In [our benchmark](../docs/benchmarks.md), 200 callers with a round trip of about 1 millisecond were about 140 times faster.

## When to use it

Use it if both of these are true:

- Many callers make the same kind of call at the same time.
- The service has one call that handles many items, such as a bulk insert.

| You have | Use |
|---|---|
| All the items already, in one slice | One bulk call, without a batcher |
| Many callers that want the same item | [`share`](../share/README.md) |
| A service without a bulk call | [`tick.Map`](../README.md) or [`pool`](../pool/README.md) |

## Example

```go
batches := 0
saveMany := func(_ context.Context, names []string) ([]int, error) {
	batches++
	ids := make([]int, len(names))
	for i, name := range names {
		ids[i] = len(name)
	}
	return ids, nil // one result for each item, in the same order
}
batcher := batch.New("save", saveMany, batch.MaxSize(3), batch.MaxWait(time.Minute), tick.Limit(1))

// Three callers, each with one item.
ids, err := tick.Map(context.Background(), 3, "caller", []string{"Ada", "Grace", "Barbara"}, batcher.Do)
fmt.Println(ids, err, "in", batches, "batch")

fmt.Println(batcher.Shutdown(context.Background()))
```

`Do` waits for the batch and returns the result of its own item.

Your function must return one result for each item, in the same order.

## Settings

| Setting | Meaning | How to choose |
|---|---|---|
| `MaxSize` | The largest number of items in one batch | The limit of your service. Minimum 1 |
| `MaxWait` | How long the first item waits for other items | The delay that a caller can accept, for example 2 ms. 0 starts the batch as soon as the limit allows |
| `tick.Limit` | The number of batches that run at the same time | What the service can handle. Minimum 1 |

A batch starts when it has `MaxSize` items, or when `MaxWait` has passed. If all batches of the limit are running, the next batch waits and collects more items.

## Errors

- **One error fails the whole batch.** Each caller of the batch gets it. To fail only one item, put an error field in your result type.
- **`batch.ErrClosed`**: the batcher is shut down, or `Shutdown` had to cancel the batch.
- **`tick.ErrNotStarted`**: the item was not in any call, so it is safe to try again.

If the context of a caller ends before its batch starts, the batcher removes the item. If it ends later, `Do` returns at once, but the batch continues because other callers need it. The item can then still have an effect.

## Rules

- **Put all the data in the item.** The context of a batch has no values from its callers. If the function needs a tenant or a user, add it to the item.
- **Return a new slice of results from each call.** The callers read it after your function has returned. If the next call writes to the same slice, a caller can get a wrong result.
- **Call `Shutdown` when no more work will come.** It runs the items that wait, and then returns. Give it a context with a timeout. If the timeout ends first, `Shutdown` cancels the batches. It returns an error if a batch then failed or never ran. If a batch ignores the cancel, the hook or the log gets the name of the batcher. See the [guide](../docs/guide.md#find-each-stuck-task).
- **Keep `Shutdown` out of your batch function**, because it would wait for itself.

## Read next

- `go doc -all github.com/leonardomso/tick/batch`: the exact behavior.
- [Guide](../docs/guide.md): a service that uses a batcher and shuts down in the correct order.
