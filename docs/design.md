# Design: decisions and reasons

What each function does is in its doc comment. This file holds why, for anyone about to change it. An entry moves only with a new decision of the owner.

tick handles concurrency as [conc](https://github.com/sourcegraph/conc) does, and adds what conc and [pond](https://github.com/alitto/pond) lack; [research.md](research.md) has the evidence. Effect (TypeScript) inspired the types and the composition. tick is plain Go and has no chained style.

## Contract

Every part of tick keeps these four. The other documents use the names.

- **Owned goroutines**: a goroutine ends before the call or the owner that started it. tick cancels, then waits.
- **Loud panics**: a panic reaches the caller as a `PanicError`. If no caller is certain to read it, it goes to `Hook.Panicked` or `slog`. `runtime.Goexit` is a failure, `ErrGoexit`.
- **Honest cancels**: an error caused by a context matches `ctx.Err()` and `context.Cause(ctx)`. Work that never ran matches `ErrNotStarted`, and work of which a part ran does not.
- **Chosen limits**: the caller chooses the limit of each fan-out. A setting that cannot work panics at the call.

## Decided by the owner

| Topic | Decision |
|---|---|
| Module path, license | `github.com/leonardomso/tick`, MIT |
| Visibility | Private. Publishing waits for the owner |
| Oldest Go version | 1.27, because `Group.Go` is a generic method |
| Failed task | Fails its group and cancels the siblings, even if the caller handled the error |
| Collecting every error | A second function, `RunAll`. A panic under it still cancels at once |
| Task names | Required |
| `Task.Wait` | Returns `(T, error)` |
| Panic in the body of `Run` | Waits for the tasks, then returns a `PanicError`. After a `Goexit` in the body or a cleanup nothing can be returned, so a panic of a task is raised again |
| A limit below 1, `Go` after `Run` returned | Panic |
| Retry | Our own, small |
| Metrics and traces | `Hook`, a struct of optional callbacks in the context. A struct can gain a field without breaking users. OpenTelemetry is a separate module |
| Who builds on whom | `Map`, `Loop` and `Stream` run on a `Group`. This costs `Stream` speed, see [benchmarks.md](benchmarks.md) |
| Second round of features | `Race`, `Hedge`, `Share`, `Breaker`, `Stream`, `Every`, `Pool.Stats`, `RateLimiter` |

## Chosen while building

The owner can overrule these.

| Topic | Choice | Reason |
|---|---|---|
| Parent ends after all work is done | No error | Finished work is kept. An error means that something was cut short |
| Body wraps the first failure | `Run` returns the wrapped error | Keeps what the caller added |
| `PanicError` | Does not unwrap to the value | `panic(ctx.Err())` must not look like a cancel |
| A panic that is only the cause of a cancel | Is not counted as a new one | Otherwise each task that stops because of it reports it again |
| Error in a `Loop` or `Every` | Fails the group; only a panic restarts | A failed task fails its group. Expected errors belong in `Retry` |
| Context given to `Pool.Go` | Covers the wait, the queue and the run | The normal meaning of a context |
| `Go` after `Pool.Shutdown` | An error, not a panic | Requests that race with a shutdown are normal |
| `Shutdown` whose context ends | Cancels, and still waits. Nil if nothing had to be cut | Owned goroutines. An error means that something was cut short |
| `NewBatcher` | Takes a `Limit` | Chosen limits |
| Context of a batch or a shared call | Has no values of its callers | One call serves many callers, and one tenant must not act for another |
| `Share` | Has no `Limit` and no `Shutdown` | Calls never outnumber callers, and the last caller waits for the end |
| Calls of a `Share` that wait for each other | The one that would close the cycle gets `ErrShareCycle` | No caller gives up on its own, so they would leak |
| Failure in `Stream` while an earlier item runs | The earlier item still finishes | What the reader sees does not depend on timing |
| Failure in `Hedge` | Starts no copy | That is the job of `Retry` |
| `Breaker` and work that never ran | Counts as neither | A refusal of a rate limiter says nothing about the service |
| `Breaker` and the context of the caller | An end of it counts as neither | A caller that gives up says nothing about the service. Use `Timeout` inside for a deadline that counts |
| Retry of `ErrBreakerOpen` | Left to `RetryIf` | A long backoff can be meant to outlast the cooldown |

## How it works

**Group.** `Go` hands a task to an idle worker, or starts one, or blocks on an unbuffered channel. A gate counts the body and all unfinished tasks; the last to leave closes the channel. After the body has returned, workers end instead of parking. A worker that ends gives up its slot and then looks for blocked callers, while a blocked caller announces itself and then looks for a slot. One of the two always sees the other. Keep that order.

**Task.** `exec` is the only place that calls user code for a task. It turns a panic into an error, calls the hook, and stores the result in a deferred function, because `Goexit` never returns. Callers therefore finish their own work in a deferred function too.

`Group.spawn` starts code of tick itself, such as a worker of `Map`. That code calls `exec` for each item, so it is not wrapped in an `exec` of its own.

**Stream.** The reader is the body of a `RunAll` group. One more goroutine takes items, starts a task for each, and puts the tasks in a queue that the reader waits on in order. It is not a task, because it must also run if the context has already ended: only the sequence knows whether any work was cut short. It takes a token from `room` before each item, and the reader gives it back with the result.

**Race and Hedge.** `contest` decides the winner. `Race` adds the limit, and `Hedge` the timer. The first copy of `Hedge` runs on the goroutine of the caller.

**Share.** Each call is a node in one graph for the whole program, and finds its node in its context. `Do` adds an edge while it waits. A caller outside any call has no node and skips the graph.

**Shutdown.** `Pool` and `Batcher` share `drain`, which waits, cancels, and knows whether the cancel reached any work. `keep` replaces a worker whose task called `Goexit`.

**RateLimiter.** Only the first in the queue holds a timer. The next slot is a base time plus a fraction `n/count` of the period, in integers, so nothing drifts.

## Limits that Go sets

- A goroutine cannot be stopped from outside, so a task must watch its context.
- The compiler does not check which errors a function returns. tick keeps plain `error`.
- A task that calls `Go` on its own full group waits until a cancel. Detecting it would cost an allocation for each task.

## Modules

`tickotel` (OpenTelemetry) and `bench` (conc, pond, `errgroup`) are separate modules, so that the core has no dependencies. Both reach the core through a `replace` directive. Before the first release of `tickotel`, require a released version of tick in its `go.mod`.
