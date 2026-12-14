# Stop a program in time

Your platform sends a signal, and kills your program 30 seconds later. Until then, some work must finish, some must stop, and some does not listen. This page shows how to end a [`Scope`](../README.md#open) or a [`Pool`](../pool/README.md) so that nothing is cut without a trace.

- [Choose how to stop](#choose-how-to-stop): `Close`, `Cancel` or `Drain`.
- [Stop loops](#stop-loops): the most common case.
- [Let the work finish, and then cancel it](#let-the-work-finish-and-then-cancel-it): the best choice if you are not sure.
- [Start so that you can stop](#start-so-that-you-can-stop): which context goes where.
- [Read the error](#read-the-error) and [know what comes after it](#after-a-drain-that-gave-up).
- [Stop several parts](#stop-several-parts), [stop a pool](#stop-a-pool), and [avoid these mistakes](#avoid-these-mistakes).

If one function contains the work, use [`Run`](../README.md#run). It waits for its tasks, so you do not need this page for it.

## Choose how to stop

Ask two questions. Can the program wait for as long as the tasks need? Do the tasks end without a cancel?

| The tasks | The program can wait | The program must stop in time |
|---|---|---|
| End by themselves, such as an upload | `Close` | `Drain` |
| Run until somebody stops them, such as a [`Loop`](../README.md#loop) | `Cancel`, and then `Close` | `Cancel`, and then `Drain` |
| Both kinds in one scope | `Cancel`, and then `Close` | `Cancel`, and then `Drain`. Or use two scopes, so that the cancel reaches only the loops |

What each call does:

| | `Close(ctx)` | `Drain(ctx)` | `Cancel()` |
|---|---|---|---|
| Refuses new tasks | Yes | Yes | Yes, because the context has ended |
| Waits | For all tasks | For all tasks, until `ctx` ends | No |
| When `ctx` ends | Cancels the tasks, and waits for them | Returns at once, and the tasks go on | Has no `ctx` |
| Can wait without end | Yes, for a task that ignores its cancel | Not for a task | No |
| Runs the cleanups | Always | If all tasks have ended | No |

**Use `Close` if you can.** It leaves no goroutine behind, and the cleanups always run. Use `Drain` if a deadline matters more than that.

## Stop loops

A loop never ends by itself. `Drain` cancels nothing, so it would always wait until its deadline. Call `Cancel` first:

```go
func (p *poller) stopInTime(ctx context.Context) error {
	p.scope.Cancel() // the loop runs until somebody stops it
	return p.scope.Drain(ctx)
}
```

`Cancel` is a normal stop. A task that then returns the error of its context is no failure, so `Drain` returns nil. If a loop ignores the cancel, `Drain` returns at the deadline and names it.

`Cancel` reaches every task of the scope, and not only the loops. Put work that must finish into a second scope.

## Let the work finish, and then cancel it

You export orders. Most exports need a few seconds, and one can hang. You want to finish what you can, stop the rest, and never miss the deadline. This takes three steps:

1. **`Drain` with most of your time.** New tasks are refused, and the others can finish.
2. **`Cancel`** if some have not finished. They can now save their work and stop.
3. **`Drain` with the rest of your time.** A task that ignores the cancel cannot hold the program back.

```go
// stopScope waits for the tasks, at most for finish and stop together.
func stopScope(scope *tick.Scope, finish, stop time.Duration) error {
	finishCtx, cancelFinish := context.WithTimeout(context.Background(), finish)
	defer cancelFinish()
	err := scope.Drain(finishCtx)

	unfinished, ok := errors.AsType[*tick.UnfinishedError](err)
	if !ok {
		return err // all tasks have ended
	}

	log.Println("cancel the tasks:", unfinished.Running)
	scope.Cancel()

	stopCtx, cancelStop := context.WithTimeout(context.Background(), stop)
	defer cancelStop()
	return scope.Drain(stopCtx)
}
```

For a limit of 30 seconds, call it with 20 and 5 seconds. Keep the rest for the cleanups and for what stops after the scope.

- **Log the names of the first step.** After `Cancel`, a task that was cut is no failure. So the second `Drain` can return nil although work was cut.
- **You lose no failure of the first step.** The second `Drain` returns it again.
- **If every task obeys its cancel, one call is enough**: `Close` with a context of 20 seconds. It cancels the rest itself, and its error says that work was cut. But it has no second deadline.

## Start so that you can stop

Most problems of a shutdown come from the start of the program. Two contexts are easy to confuse:

```go
// In a real program, use signal.NotifyContext here.
signalCtx, stopSignals := context.WithTimeout(ctx, 10*time.Millisecond)
defer stopSignals()

// The tasks must not end with the signal, so that they can finish.
exports := tick.Open(context.WithoutCancel(signalCtx), 4)
exports.Group().Cleanup("close-file", closeFile)
exports.Go("export-orders", exportOrders)

<-signalCtx.Done()
err := stopScope(exports, 20*time.Second, 5*time.Second)
```

- **Give `Open` a context that does not end with the signal**, if the tasks must finish. `context.WithoutCancel` keeps the values and the [`Hook`](../README.md#see-each-task). If `Open` gets the context of the signal, the signal cancels all tasks before you call `Drain`.
- **Give `Drain` a new context with a timeout.** The context of the signal has already ended. A context that comes from it has ended too, and `Drain` then gives up at once.
- **Register with `Cleanup` what the tasks use**, such as a file or a connection. Do not close it after `Drain`, and not with `defer`. If `Drain` gave up, a task still uses it. A cleanup runs only after the last task.
- **Set a timeout inside each cleanup.** The context of a cleanup never ends, and that of `Drain` does not limit it.
- **Give each task a name that you recognize.** The name is all that you see when the task does not stop.

## Read the error

| The result of `Drain` | What happened | What to do |
|---|---|---|
| nil | All tasks ended, without a failure. The cleanups ran | Nothing |
| It has no `UnfinishedError` | All tasks ended, and the cleanups ran. One of them failed | Handle it as the error of [`Close`](../README.md#open) |
| `errors.AsType[*tick.UnfinishedError](err)` finds one | The time is over, and tasks still run | Log the names in `Running`. Then cancel, wait longer, or end the program |

Look for the `UnfinishedError` first. `context.DeadlineExceeded` is not enough, because a task can fail with a timeout of its own.

The error with an `UnfinishedError` also has the failures until then. So log the whole error, and not only the names. `Running` is empty if the only tasks that are left have not started yet.

## After a `Drain` that gave up

The scope is closed for new tasks, and everything else goes on:

| What | What happens |
|---|---|
| The tasks | Go on. Nobody canceled their context |
| Calls of `Go` that already waited for the limit | Still start their tasks |
| A task that fails now | Cancels the others, as always. [`Hook.Lost`](guide.md#find-each-lost-error), or the log, gets the error at once |
| A task that panics now | `Hook.Panicked`, or the log, gets the panic at once |
| The cleanups | Wait for a later `Close` or `Drain` that sees the end of all tasks |

You have three choices:

- **End the program.** This cuts the tasks, and no cleanup runs. So write tasks that can be cut, or that another start of the program can repeat.
- **Wait longer** with another `Drain`.
- **Call `Cancel`, and then `Drain` or `Close`.**

Some programs go on, such as a test, or a server that reloads a part. There, call `Close` after a `Drain` that gave up. If not, the cleanups never run.

## Stop several parts

Your program has an HTTP server, a scope that exports orders, and a pool that writes them. Stop first what creates work, and last what does the work:

1. The server, which starts exports.
2. The scope, whose tasks give work to the pool.
3. The pool.

In the other order, the exports fail, because the pool refuses their work.

**One deadline for all parts is simple and safe.** Give the same context to each `Drain`, one after the other. If the first part needs all the time, the next `Drain` still refuses new tasks. Then it returns at once with the names of its tasks. The whole shutdown ends at the deadline, apart from the cleanups.

With a timeout for each part, one slow part does not take the time of the others. Then the sum must be less than the time that your platform gives you. [`Example_service`](guide.md#write-a-service) does this with `Shutdown`.

## Stop a pool

A [`Pool`](../pool/README.md#shut-down) has the same two ways to end, and other names:

| | Scope | Pool |
|---|---|---|
| Waits, and cancels when its context ends | `Close` | `Shutdown` |
| Waits, and cancels nothing | `Drain` | `Drain` |
| Asks the tasks to stop, and does not wait | `Cancel` | Has none |
| A failed task cancels the others | Yes | No |
| The error of a `Drain` that gave up | Has the names | Has the numbers of the tasks that run and wait |

**For work that must never be canceled, such as a payment, use a pool.** In a scope, `Drain` does not cancel such a task, but the failure of another task does. If the task must be in a scope, let it ignore the cancel: use `context.WithoutCancel(ctx)` inside, with a timeout of its own.

A pool has no `Cancel`. So after a `Drain` that gave up, call `Shutdown` only if its tasks obey their cancel. If not, end the program.

## Avoid these mistakes

| Mistake | What you see | Do this |
|---|---|---|
| `Drain` without `Cancel` in a scope with a loop | Each shutdown takes the whole timeout, and the error names the loop | Call `Cancel` first |
| `Drain` with the context of the signal | `Drain` returns at once, with `context.Canceled` | Make a new context with a timeout |
| `Open` with the context of the signal, for work that must finish | The signal cancels the work | Use `context.WithoutCancel` |
| `defer file.Close()` beside a `Drain` | A task that still runs fails with "file already closed" | Use `Cleanup` |
| A `Drain` as long as the limit of the platform | The platform kills the program during the cleanups | Keep some seconds for the rest |
| The error of `Drain` is ignored | Work is cut, and nobody knows | Log it, with the names |
| `Drain` or `Close` in a task, in a cleanup, or in `Hook.Lost` of the same scope | The call waits for itself | Tell the owner, for example through a channel, and let the owner call it |

Reference: [`tick.Open`](https://pkg.go.dev/github.com/leonardomso/tick#Open), [`Scope.Drain`](https://pkg.go.dev/github.com/leonardomso/tick#Scope.Drain), [`Scope.Close`](https://pkg.go.dev/github.com/leonardomso/tick#Scope.Close), [`Scope.Cancel`](https://pkg.go.dev/github.com/leonardomso/tick#Scope.Cancel), [`tick.UnfinishedError`](https://pkg.go.dev/github.com/leonardomso/tick#UnfinishedError), [`Pool.Drain`](https://pkg.go.dev/github.com/leonardomso/tick/pool#Pool.Drain), [`Pool.Shutdown`](https://pkg.go.dev/github.com/leonardomso/tick/pool#Pool.Shutdown)
