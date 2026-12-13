# share

Package `share` joins calls for the same key into one call, as `singleflight` does. All the callers get its result.

## At a glance

- Use [`share.New`](#example) once for each kind of call, when the program starts.
- Use [`Do`](#example) in each caller, with the key of what it needs.
- Use [`share.NewWith`](#keep-the-trace-of-a-request) if the trace of a request must show the call.
- Read [what happens when a caller leaves](#what-happens-when-a-caller-leaves) if your callers have short deadlines.
- Read [calls inside calls](#calls-inside-calls) if your function needs the result of another key.

## Why you need it

Your front page comes from a cache. One second after midnight its entry expires. At that moment 200 requests find nothing, and each one sends the same slow query to the database. The database does the same work 200 times, and everything becomes slow.

With a `Share`, the first request sends the query. The other 199 wait for it and get the same result. The database sees one query.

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
// When the program starts:
users := share.New("load-user", loadUser)

// In each request:
user, err := users.Do(ctx, "42")
```

`loadUser` is your function. It gets a context and the key, here the ID of the user.

The first argument of `New` is the name of the `Share`. You see it in panics, in the hook and in the log.

Create one `Share` for each kind of call, when the program starts. All callers must use the same one.

Reference: [`share.New`](https://pkg.go.dev/github.com/leonardomso/tick/share#New), [`share.Share`](https://pkg.go.dev/github.com/leonardomso/tick/share#Share), [`Share.Do`](https://pkg.go.dev/github.com/leonardomso/tick/share#Share.Do)

## What happens when a caller leaves

Ten callers wait for one call, and one of them gives up. The other nine still need the answer. So each caller passes its own context to `Do`:

1. The context of one caller ends. That caller returns at once, and the call continues for the others.
2. The context of the last caller ends. `Do` cancels the call and waits for its end.

So one caller with a short deadline does not fail the others.

A caller that comes during the cancel starts a new call. It does not get the canceled one.

If the call ignores its cancel, the last caller waits for it. After 10 seconds, the hook or the log gets the name of the `Share`. The [guide](../docs/guide.md#find-each-stuck-task) explains these reports.

## Keep the trace of a request

One request is slow, and you open its trace. The call is not in it, because a call belongs to many requests and has no values of them. `NewWith` takes a `Policy`, whose `Values` can give the call the values of the caller that started it:

```go
users := share.NewWith("load-user", loadUser, share.Policy{
	Values: share.FirstCaller,
})
```

| `Values` | The context of a call has |
|---|---|
| [`NoValues`](https://pkg.go.dev/github.com/leonardomso/tick/share#NoValues) | Only the hook of the first caller. This is the default, also for `New` |
| [`FirstCaller`](https://pkg.go.dev/github.com/leonardomso/tick/share#FirstCaller) | All the values of the first caller. It does not have the deadline or the cancel |

Use these values only for logs and traces. The other callers get the same result. If your function reads the tenant from the context, a caller gets the data of another tenant.

Reference: [`share.NewWith`](https://pkg.go.dev/github.com/leonardomso/tick/share#NewWith), [`share.Policy`](https://pkg.go.dev/github.com/leonardomso/tick/share#Policy), [`share.Values`](https://pkg.go.dev/github.com/leonardomso/tick/share#Values)

## Calls inside calls

The price of a set depends on the price of one cup. So the call for one key asks for another key. This works, also between two different `Share`s:

```go
var prices *share.Share[string, int]

priceOf := func(ctx context.Context, product string) (int, error) {
	if product == "cup" {
		return 5, nil
	}

	cup, err := prices.Do(ctx, "cup") // the ctx of this function
	if err != nil {
		return 0, err
	}
	return 4 * cup, nil
}
prices = share.New("price", priceOf)
```

Now suppose that the call for `a` asks for `b`, and the call for `b` asks for `a`. Both would wait without end. `Do` finds this circle and returns `ErrCycle`.

- Pass the `ctx` that your function got. `Do` finds a circle only with that context.
- `Do` does not see a circle that goes through a [`Batcher`](../batch/README.md), because a batch has its own context.

Reference: [`share.ErrCycle`](https://pkg.go.dev/github.com/leonardomso/tick/share#ErrCycle)

## Errors

- **An error of your function** goes to each caller.
- **A panic of your function** goes to each caller too, as a [`tick.PanicError`](https://pkg.go.dev/github.com/leonardomso/tick#PanicError). It is also reported once, through `tick.Hook` or the log.
- **`share.ErrCycle`**: the calls would [wait for each other](#calls-inside-calls). The call never ran.
- **[`tick.ErrNotStarted`](https://pkg.go.dev/github.com/leonardomso/tick#ErrNotStarted)**: the context ended before `Do`, or `Do` returned `ErrCycle`.

## Rules

- **Put everything that changes the answer in the key.** If the answer depends on the tenant, the key needs the tenant. If not, one tenant gets the data of another tenant.
- **Do not read values from the context in your function.** The call serves many callers, so its context has no values from them. The [values of the first caller](#keep-the-trace-of-a-request) are only for logs and traces.
- **Treat the result as read-only.** All callers get the same value. If it is a pointer, a slice or a map, a change is visible to all of them.

A `Share` needs no shutdown and no limit. It runs a call only while a caller waits for it.

## Read next

- [Reference](https://pkg.go.dev/github.com/leonardomso/tick/share): the exact behavior of each name.
- [Guide](../docs/guide.md): how the parts work together.
