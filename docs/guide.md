# Guide: combining the parts

`go doc` describes each function alone. This guide covers what appears when you use several together. The code lives in [example_test.go](../example_test.go), where the tests run it.

## Stack wrappers

Order from the outside in: **Retry, Breaker, Hedge, RateLimiter, Timeout**, then the call. `Example_client` is this stack. Leave out what you do not need, and keep the order.

| Pair, outer first | Why this way |
|---|---|
| Retry, Breaker | Each attempt asks the breaker, so retries stop reaching a service that is down |
| Breaker, Hedge | The copies of one request count as one result |
| Hedge, RateLimiter | Each copy takes a turn. The other way round, copies pass the limit |
| RateLimiter, Timeout | The wait for a turn does not use up the time of the request |

Two settings go with it:

- Give `Retry` a `RetryIf` that returns false for `ErrBreakerOpen`. Otherwise the attempts are spent on refusals.
- Create one `Breaker` and one `RateLimiter` for each service, at startup. Their state is the point: a new one for each request never opens and never waits.

## Read an error

Test for these in order, since an error can match several:

| Test | Meaning | Usual reaction |
|---|---|---|
| `errors.AsType[*tick.PanicError](err)` | A bug | Log `Stack`, do not retry |
| `errors.Is(err, tick.ErrNotStarted)` | The work never ran. For `Run`, `RunAll` and `Stream`, which cover several tasks: one of them never ran | Safe to try again, even if it has side effects. For those three, only if all of it is safe to repeat |
| `errors.Is(err, context.Canceled)` or `DeadlineExceeded` | The work was cut short | It may have had an effect |
| Anything else | The task failed | Its own error, as the task returned it |

`ErrNotStarted` comes with a reason that also matches: `ErrPoolFull`, `ErrPoolClosed`, `ErrBatcherClosed`, `ErrBreakerOpen`, `ErrShareCycle`, or the error of the context.

Panics reach you on one of two paths. Where a caller is certain to read the result, the panic is in the returned error. Where nobody may read it (`Pool`, `Batcher`, `Share`, a restarted `Loop`, the loser of a `Race`), it also goes to `Hook.Panicked`, or to `slog` without a hook. Each layer that passes a panic on reports it, so a panic in a batch that a pool job waits for is reported twice. An ordinary error of a `Pool` task is only in its `Task`, in `Hook.TaskEnd` and in `Pool.Stats`, so handle it inside the task if you ignore the `Task`.

## Choose the context

| Part | The task runs with |
|---|---|
| `Run`, `Map`, `Stream`, `Race`, the wrappers | Your context: its end and its values |
| `Pool` | The same. Pass `context.WithoutCancel(ctx)` for a job that must outlive the request |
| `Batcher`, `Share` | A context of their own, with the `Hook` of the first caller but no other values, since one call serves several callers. Put what it needs, such as a tenant, into the item or the key |
| `Group.Cleanup` | Your values, and no end. Set a timeout inside |

A tenant that is missing from the key of a `Share` gives one tenant the answer of another.

## Write a service

`Example_service` is a complete one, with an HTTP server, a pool, a batcher and a repeated job. Its rules:

1. One `Run` around the life of the service, with a context that ends on a signal.
2. A limit with one slot for each task that runs until the end. With too few, `Go` blocks until the shutdown.
3. Create each `Pool` and `Batcher` before its users, and register its `Shutdown` with `Group.Cleanup` at once. Cleanups run in reverse order, after all tasks have ended, so users stop before what they use.
4. Give each `Shutdown` its own timeout. The stages run one after the other, so the total is their sum: keep it below the time that your platform allows.
5. Derive the `BaseContext` of the server from the context of `Run`, without its end. Requests then carry the `Hook`, and can still finish during the shutdown.

Done when `Run` returns nil after a signal, and within that time.

## Errors for each item

`Map` stops at the first failure. To get each result or error, start a task for each item with `RunAll` and keep the tasks, then read them with `Wait`. A function given to `Batcher` fails all its callers with one error; to fail one item, put the error in the result type.
