# share

Package `share` joins calls for the same key into one call. All the callers get its result.

## Why you need it

Suppose that a popular entry of a cache expires. At that moment, 200 requests ask for it, and each request sends the same query to the database. The database does the same work 200 times, and it can stop.

With a `Share`, the first request starts the query. The other 199 requests wait for it and get the same result.

## When to use it

| You have | Use |
|---|---|
| Many callers that ask for the same key at the same time | `share` |
| Callers that ask for the same key at different times | A cache. Put a `Share` behind it, for the moment when an entry expires |
| Many callers that ask for different keys | [`batch`](../batch/README.md) |
| A call that changes data | A direct call. Callers of a `Share` get one change, not one change each |

A `Share` is not a cache. It forgets the result when the call ends.

## Example

```go
s := share.New("load", func(_ context.Context, id string) (string, error) {
	return "user " + id, nil
})
// Callers that ask for the same id while a call runs share it.
v, err := s.Do(context.Background(), "42")
```

Create one `Share` for each kind of call, when the program starts. All callers must use the same one.

## What happens when a caller leaves

Each caller passes its own context to `Do`.

1. The context of one caller ends. That caller returns at once, and the call continues for the others.
2. The context of the last caller ends. `Do` cancels the call and waits for its end.

So one caller with a short deadline does not fail the others.

If the call ignores its cancel, the last caller waits for it. After 10 seconds, the hook or the log gets the name of the `Share`. The [guide](../docs/guide.md#find-each-stuck-task) explains these reports.

## Errors

- **An error or a panic of the call goes to each caller.** A panic is also reported once, through `tick.Hook` or the log.
- **`share.ErrCycle`**: the calls would wait for each other without end. For example, the call for `a` asks for `b`, and the call for `b` asks for `a`. The call never ran.
- **`tick.ErrNotStarted`**: the context ended before `Do`, or `Do` returned `ErrCycle`.

## Rules

- **Put everything that changes the answer in the key.** If the answer depends on the tenant, the key needs the tenant. If not, one tenant gets the data of another tenant.
- **Do not read values from the context in your function.** The call serves many callers, so its context has no values from them.
- **Treat the result as read-only.** All callers get the same value. If it is a pointer, a slice or a map, a change is visible to all of them.
- **Pass the given `ctx` to each nested `Do`.** `ErrCycle` works only with that context.

A `Share` needs no shutdown and no limit. It runs a call only while a caller waits for it.

## Read next

- `go doc -all github.com/leonardomso/tick/share`: the exact behavior.
- [Guide](../docs/guide.md): how the parts work together.
