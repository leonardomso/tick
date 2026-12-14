# Design: the decisions and their reasons

Read this before you change tick. The doc comments say **what** each function does. This file says **why**. Before you change a decision, open an issue.

tick does for concurrency what [conc](https://github.com/sourcegraph/conc) does, and adds what conc and [pond](https://github.com/alitto/pond) do not have. The types and the way to combine parts come from Effect, a library for TypeScript. tick is plain Go, without a chained style.

## Contract

Each part of tick keeps these four rules. All other documents use their names.

- **Owned goroutines**: a goroutine ends before the call or the owner that started it. tick cancels, and then waits.
- **Loud panics**: a panic becomes a `PanicError` for the caller. If it is not certain that a caller reads it, the panic also goes to `Hook.Panicked` or `slog`. `runtime.Goexit` is a failure too: `ErrGoexit`.
- **Honest cancels**: an error from a context matches `ctx.Err()` and `context.Cause(ctx)`. Work that never ran matches `ErrNotStarted`. Work that ran in part does not match it.
- **Chosen limits**: the caller chooses each limit. A setting that cannot work panics at the call.

## Decisions

| Topic | Decision |
|---|---|
| Oldest Go version | 1.27, because `Group.Go` is a generic method |
| A task fails | The group fails and cancels the other tasks, also if the caller handled the error |
| Collect all errors | `RunAll`, a separate function. A panic still cancels at once. `RunJoin` also returns all errors, but the first one cancels, as in `Run`. Three names are easier to read than a setting |
| Work that belongs to a value, and not to a function | `Open` returns a `Scope`. `Run` comes first in all documents, because nobody can forget to close it. A `Scope` has no finalizer that closes it, because tick could only guess the moment |
| What `Scope.Close` returns | All failures, as `RunJoin`. The owner of a scope has no other place to see the later ones |
| `Scope.Cancel` | A normal stop. Tasks that end with the error of their context are then no failures. The end of the context of `Close` cuts work, so it is an error |
| A scope that must return in time | `Scope.Drain`, a second method, for the same reason as `Pool.Drain`. `Close` promises that no goroutine stays behind. Use `Close` if each task obeys its cancel. Use `Cancel` and then `Drain` for loops, and `Drain` alone for work that ends by itself, if the program must stop in time. [shutdown.md](shutdown.md) explains the choice |
| The error of a `Scope.Drain` that gives up | Has an `UnfinishedError` with names, and not with numbers as for a pool. The tasks of a pool share one name, and those of a scope do not |
| `Go` after `Scope.Close` | A task with an error, and no panic. The two calls can come at the same time, and nobody can avoid that. The error is reported if nobody reads it |
| Names of tasks | Required |
| `Task.Wait` | Returns `(T, error)` |
| Panic in the body of `Run` | `Run` waits for the tasks and returns a `PanicError` |
| `Goexit` in the body or a cleanup | `Run` cannot return. If a task panicked, `Run` raises that panic again |
| Limit below 1, or `Go` after `Run` returned | Panic |
| A mistake of the caller | tick makes it impossible if the types can. If not, it panics at the call, then it reports, and last it documents. A document protects only those who read it |
| Settings | The fields of a struct whose name ends in `Policy`, so that nobody can swap two numbers. `Hedge` has only a time and a number. If you swap them, the time has no unit, and `Hedge` panics |
| A time above 0 and below 1us in a setting | Panics at the call. `10` is a time of 10ns in Go, and compiles where `10*time.Millisecond` was the intention. `Timeout` accepts it, because its time is often computed. So does `StuckAfter`, whose reports show the mistake |
| `Retry` with more than one attempt and no `Backoff` | Panics at the call. Many callers that try again at once can overload a service |
| Retry | Our own, and small |
| `RetryPolicy.Delay` | Replaces the wait of `Backoff`, without its maximum and without a random part. The service knows better when to come back |
| The state of a `Breaker` | `State` is for people and metrics. `Allow` and `Wrap` decide, because only they can take the trial in one step |
| `Breaker.Allow` | Returns a value with `Record`, and not a function. A trial without a `Record` ends after one `Cooldown`. If not, one forgotten call would close the service for ever. A trial of `Wrap` always ends, so it has no such time |
| `OnChange` of a `Breaker` | Runs without the lock, one call at a time and in order. So it can use the breaker, and a log shows the true history. The model `changes` checks this |
| A pool that must return in time | `Pool.Drain`, a second method. `Shutdown` keeps its promise that no goroutine stays behind. A setting of `Shutdown` would make that promise depend on another line of code |
| A pool without a limit of workers | `Workers: int(tick.NoLimit)`. The caller must write it, so the limit is still chosen |
| An error of a pool task that nobody read | Goes to `Hook.Lost` or the log, when the garbage collector finds the task. The caller can call `Wait` at any later time, so nobody can know it earlier. Only a failed task pays for it, with 4 allocations and about 1 microsecond. The report runs on a goroutine without an owner. It is the only one in tick, because the task has no owner any more |
| Metrics and traces | `Hook`, a struct of optional functions in the context. A new field does not break users. OpenTelemetry is a separate module |
| Base of the other parts | `Map`, `Loop` and `Stream` run on a `Group`. So one scheduler decides when work starts |
| Packages | One for each area: `pool`, `batch`, `share` and `guard` beside `tick`. Shared code is in `internal` |
| Root directory | Only the names, the comments and the examples. The code of `tick` is in `internal`. A reader makes one more step, and users see no difference |
| Lint | Every linter is on, except those that .golangci.yml turns off with a reason. GitHub runs it |
| A failure in `StreamUnordered` | The first failure in time is the last value. It cancels the other calls and ends the stream |
| The item of a result in `StreamUnordered` | The reader does not get it. It has the same type as `Stream`, so you can change one to the other. A function that needs the item returns it too |
| `NoLimit` in a stream | Panics. The limit of a stream also bounds the results that wait for the reader |
| The body of `Run`, `Collect` and `StreamTasks` | Gets a context, which ends after a failure or when the reader leaves. If `Run` gave only the group, the body would use the outer context. Then it would not see a failure, and `Run` would return late |
| A function without a result | Returns `None`, an alias of `struct{}`. A second form of `Run` and `Go` without a result would double the names. A result must go through a return value, because a shared variable invites a data race |
| A task that ignores its cancel | tick names it, through `Hook.Stuck` or the log, after `Hook.StuckAfter`. This is on by default, with 10 seconds. It is true wherever tick waits for canceled work. tick still waits |
| `Timeout` and stuck tasks | No report, because it would cost a timer for each call. The group around it reports |
| `Try` | Always calls the function, also if the context has ended |
| Speed | At least as fast as conc for the same work, and without more allocations. The contract comes first. [benchmarks.md](benchmarks.md) has the cases where tick is slower |
| Models | Each scheduler has a [model](../models/README.md) in TLA+, and GitHub checks it |
| A nil function | `batch.New`, `share.New` and the wrappers of `guard` panic when the program creates them. The stack of a later call does not show that place. A nil task is a `PanicError` with the name of the task |
| Unsafe code | None. No `unsafe` and no `go:linkname`, also if they are faster |

## Special cases

| Topic | Behavior | Reason |
|---|---|---|
| A cancel, and an error that says more than the cancel | The failure in it counts. In `errors.Join(ctx.Err(), errFlush)`, the cancel is no news and `errFlush` is. An error with two `%w` is kept as a whole | A cancel must never hide a failure. Earlier versions dropped the whole error |
| A cancel, and a task that adds words to the error of its context | `Run` returns the words of the first task, and adds the cause if it is not there | "copy table users: context canceled" says more than "context canceled" |
| An error that is joined with `ErrStop` | The loop stops, and the rest of the error is a failure | `ErrStop` says only that the loop must stop |
| The context of a pool task ends while the task is in the queue | The task leaves the queue at once, and its place is free | A canceled task must not make the pool refuse others |
| A task of a key leaves the queue | The tasks of the key behind it keep their order | It was only one of them |
| The garbage collector takes a task while `Wait` reads its error | No report | The caller has the error. The model `lost` checks this |
| A `Drain` whose context ends | Returns at once, and cancels nothing. The tasks in the queue still run | The owner keeps the goroutines, and can call `Shutdown` later |
| A `Scope.Drain` that gives up, and loops | It does not stop them, because it cancels nothing. The owner calls `Scope.Cancel` first | A cancel would also reach the tasks that must not be canceled |
| The cleanups of a scope after a `Drain` that gave up | Run in a later `Close` or `Drain` that sees the end of all tasks, or never | A cleanup needs a caller that owns it and gets its error. If the last task ran them, they would run without an owner |
| A task of a scope fails after a `Drain` gave up | `Hook.Lost` gets the error at once, on the goroutine of the task. `Close` returns it too | The owner can be gone. Each failure is in the error of that `Drain`, or goes to `Lost`, and never both |
| `Scope.Drain` with a context that has ended, after the last `Task.Wait` | Finishes as normal, although a worker can still be on its way out | The owner knows that the tasks have ended, so an error would be wrong |
| A hook that blocks while it gets a report of a scope | A `Drain` still returns in time. For a panic or a lost error, the task counts as running. For a stuck task, the report goes on, and the next `Close` waits for it | The hook is code of the user |
| `WaitForAnswer` of a `Batcher`, and a caller who leaves before the start | Returns at once with `ErrNotStarted`. Only a batch that runs makes it wait | Then each other error is that of the batch, and the caller always knows |
| The context ends after all work is done | No error | The work is complete. An error means that work was cut |
| The body wraps the first failure | `Run` returns the wrapped error | It keeps the details that the caller added |
| `PanicError` | Does not unwrap to the value | `panic(ctx.Err())` must not look like a cancel |
| A panic cancels other tasks, and they return it as the cause | Counts as one panic | If not, each task reports the same panic again |
| An error in `Loop` or `Every` | The group fails. Only a panic restarts the function | A failed task fails its group. Use `Retry` for expected errors |
| The context of `Pool.Go` | Covers the wait, the queue and the run | This is the normal meaning of a context |
| `Go` after `Pool.Shutdown` | An error, not a panic | Requests can arrive during a shutdown. This is normal |
| The context of `Shutdown` ends | `Shutdown` cancels, and still waits. It returns nil if no work was cut. Work that ends without an error was not cut. Work that fails after the cancel was cut, because nobody can know the reason. Dropped work was cut | Owned goroutines |
| The order of a key in a `Pool` | The order in which the calls got a place in the queue | Two calls at the same time have no other order |
| A caller of `GoKey` whose key is busy, with a full queue | Waits, and later callers whose task can run on a free worker go first | A busy key must not hold back other work |
| A key that cannot be compared, such as an interface with a slice | `GoKey` panics in the caller, before the pool changes | It is a bug in the program, and the pool must stay correct |
| A key that is not equal to itself, such as NaN | Its task runs without an order | It is equal to no other key, also for `==` |
| A pool or a batcher without work | Has no goroutine, also if its owner never calls `Shutdown`. A pool keeps them for one or two seconds after the last task | A forgotten pool must not leak. A goroutine that ends at once made a task with a large stack 9 times slower, because the next one had to grow its stack again |
| A very large `Queue` | Works, because the queue takes memory only for tasks that wait | No setting fails without a reason |
| `batch.New` | Takes a `Limit` | Chosen limits |
| The context of a batch or a shared call | Has no values of the callers, unless the program asks for those of the first one with `FirstCaller` | One call serves many callers. One tenant must not act for another. But a trace needs the values, so the owner can choose them |
| The first caller of a batch, for `FirstCaller` | The first one that still waits when the batch starts | A caller who left has no item in the batch |
| `Share` | Has no `Limit` and no `Shutdown` | Each call has a caller that waits, so there are never more calls than callers |
| Calls of a `Share` that wait for each other | The last one gets `share.ErrCycle` | If not, they would wait without end |
| An item of a `Stream` fails while an earlier item runs | The earlier item finishes first | The reader sees the same result each time |
| A result of `StreamUnordered` is ready after the first failure | The reader does not get it. A panic goes to the hook | The first failure is the last value, so nothing can follow it. The reader gets the error at once |
| The end of the context cuts an item of `StreamUnordered` | Counts as a failure. Later results are lost, also those of calls that ignored the cancel | One rule for each failure. `Stream` gives such results if they come before the cut item in order |
| An item of a `MapAll` fails | The other items continue. A panic cancels them | An error is expected, and a panic is a bug |
| A task of a `CollectAll` fails | The other tasks continue. An error of its function cancels no task either. A panic cancels them | As in `MapAll` |
| The results of a `CollectAll` whose function panicked | Returned beside the error | The caller can always see how each task ended |
| A negative number for `ForEachIndex` | Panics | It is always a bug of the caller |
| The value of `NoLimit` | The largest `int` | Then "fewer than the limit" is always true, without a special case. No code may add to a limit |
| The value of an item of `MapAll` or a task of `CollectAll` that failed | Kept beside the error | The function can return a part of the result |
| A task of a `StreamTasks` fails | The context of its function ends, and not that of the other tasks | The function must stop, but earlier tasks must finish |
| A `Go` of `StreamTasks` that still waits when the function returns | Counts. A later `Go` panics | The call came in time |
| A copy of a `Hedge` fails | No new copy starts | This is the job of `Retry` |
| A call in a `Breaker` never ran | Does not count | A refusal by a rate limiter says nothing about the service |
| The caller of a `Breaker` cancels | Does not count | It says nothing about the service. For a deadline that counts, put `Timeout` inside |
| The time of `StuckAfter` | Starts when the context has ended and the owner waits. While the body of `Run` runs, the owner does not wait | To know the moment of a cancel before that, each group would need more memory |
| A stuck task in a nested group | Each owner reports its own task, also the outer one | An owner cannot know why its task does not end. The names together show the way to the cause |
| The first copy of a `Hedge` ignores the end of the parent | Reported only if another copy ends, or would have started | It runs on the goroutine of the caller. To watch the parent would cost about 8 allocations for each `Hedge` that starts a second copy |
| A stuck producer of a stream | Has the name of the stream, or `StreamTasks` | It has no other name. Its panics use these names too |
| A panic or a `Goexit` in `Stuck` | As in `Panicked`: a panic goes to the log, with the report. The other tasks are still reported | The function only observes, so it must not change a result |
| A method of a user's error panics | A `PanicError` of the task | If not, it ends the program or keeps a lock |
| The cause of a context has a method that panics | Still a cancel. The text has the panic | The caller of cancel is not a task |
| A `Timeout` of 0 or below | Runs the function with an ended context | Durations are often computed, and then 0 means that no time is left |
| Releases | release-please makes them from the commits. GitHub creates a tag only after all checks pass on `main` | A release is one merge, and nobody writes a version by hand. It knows two modules in one repository |
| Retry of `ErrBreakerOpen` | `RetryIf` decides | With a long backoff, the retry can come after the cooldown |

## Packages

| Package | Contents | Why it is separate |
|---|---|---|
| `tick` | The names for work that ends with its call, and the names that all packages use. The code is in `internal` | Most programs need only this |
| `pool`, `batch` | Workers that an owner must shut down | They live longer than one call |
| `share` | One call for many callers | It has its own errors and its own graph of calls |
| `guard` | `Timeout`, `Retry`, `Hedge`, `Breaker`, `RateLimiter` | They need no group. Users combine them, so they are in one package |
| `internal` | See its [README](../internal/README.md) | Shared code that users must not see |

**Imports go in one direction.** `pool`, `batch`, `share` and `guard` import `tick`. `tick` imports `internal`. Nothing in `internal` imports `tick`, except the tests, and the linter checks this.

**`Group` and `RestartPolicy` are types of `tick`,** made from a type of `internal` with the same fields. A conversion between the two costs nothing. So `go doc` shows their methods and fields, and the methods that only tick may use stay hidden.

**Some types have two comments.** `Task`, `Result`, `Hook`, `TaskInfo`, `PanicError` and `Backoff` are in `internal/core`, because other packages need parts of them that users must not see. `tick` gives them to users as aliases. Go does not show the fields and methods of such an alias. So the comments in tick.go list them. Change both comments together.

## How it works

Each part has its package in `internal`. Names such as `Exec` and `Drain` are in `internal/core`.

**Group.** `scheduler` decides which task runs, and where. `outcome` decides what the failures mean. Neither knows the other.

`Go` gives a task a slot and puts it in a list. If no slot is free, it waits. A worker that ends a task does three things under one lock: it gives back the slot, admits the first caller that waits, and takes the next task.

A worker that takes a task while others remain first calls the next worker. So every ready task gets a worker, even if no other task ends. The last one to leave closes the group.

To wake a worker costs more than a tiny task. So after a tiny task, a group calls only one worker at a time. `Calls` in `internal/core` measures how long such a worker needs to come. If it comes late, all CPUs are busy, and each task gets its own worker for some time.

tick never calls `runtime.Gosched`. On an idle machine it can make tiny tasks faster. But if all CPUs are busy, the goroutine waits behind all the others, for up to 20 ms and more. [benchmarks.md](benchmarks.md#busy-cpus) has the numbers.

After the body has returned, workers end and do not wait for more tasks. A `Scope` has no body, so its workers never wait. A scope without tasks then holds no goroutine.

`Close` and `Drain` of a `Scope` have the same three steps. The first call ends the body, and nobody can start a task after that. Then each call waits on its own for a channel that closes after the last task. It cannot wait for the end of the context, because `Cancel` ends that earlier. The first call that sees the last task end runs the cleanups, and the others wait for that. All the calls share one watch for stuck tasks, so `Hook.Stuck` gets each task once.

`outcome` has three modes: keep the first failure, keep all, or keep all and cancel. `Split` in `internal/core` divides an error into what is news and what the cancel explains. `Run`, `Loop`, `Pool`, `Share` and `Batcher` all use it, so a failure beside a cancel means the same everywhere.

`Run` waits only for the end of its context. A cancel ends it, and so does the last task. After a cancel, the group looks at its list of running tasks once, when `StuckAfter` has passed. It needs only one look, because no task starts after a cancel. The place of a task in that list is a part of the task, so the list needs no memory. Workers change it under the lock that they already hold.

**Stuck tasks.** `WatchStuck` in `internal/core` has the timer, and its owner stops it before it returns. The owner makes the timer, and only when it waits for canceled work. So a call without a cancel needs no timer. No timer or goroutine serves several calls, because a test with `testing/synctest` cannot share them with others.

**Task.** `Exec` is the only place that calls a function of the user for a task. It changes a panic into an error, calls the hook, and stores the result in a deferred function. It must be deferred because `Goexit` never returns. For the same reason, the callers of `Exec` also finish their work in a deferred function.

`Group.Spawn` starts code of tick, such as a worker of `Map`. That code protects the functions that it calls itself.

**Items.** `Map`, `MapAll`, `ForEach` and `ForEachIndex` share the code of `internal/item`. The workers take items with one atomic index. One deferred function protects all the calls of a worker, because one for each call costs more than a short call. If the first item of a worker is slow, `Map` starts one worker for each CPU at once. After its first item, a worker uses a loop that fits the kind of function. Only a hook needs the general loop for all items.

**Stream.** The producer puts the items in a `Queue` of `internal/item`. The workers are tasks of a group, and an item has no task of its own. The reader takes the results from a ring, in order.

- The producer is not a task, because it must run even if the context has ended. Only the sequence knows if there was more work to cut.
- After a cancel, the queue names the calls that still run, and the producer if it has not ended.
- The producer waits while the ring has `limit` results that the reader has not taken. So the number of unread results has a limit.
- A worker that takes an item wakes the next worker if more items wait. So a few short items do not wake many workers.
- If the context ends, the reader refuses the items that no worker has taken. After a failure, no item in the queue starts.
- A call can fail with an error that matches `context.Canceled`, although nothing was canceled. The stream records this when the call ends. So a later cancel or panic does not replace that error.

**StreamUnordered.** It is the same code, with `ByEnd` in the queue. A result takes the next place without a result, and not the place of its item. That place is always free, because a worker has already taken the item that was there.

- The group cancels its tasks on each failure, as that of `Run` does. The queue stores the failure and cancels the group in one step, so no result can come in between.
- If `items` fails, the queue closes after the results that are ready at that moment.

**Race and Hedge.** `contest.Contest` starts the copies, finds the winner and waits for all copies. `Race` gives it a limit, and `Hedge` a delay. The first copy of `Hedge` runs on the goroutine of the caller. If it calls `Goexit`, the deferred `Close` ends the contest. To look for stuck copies, `Hedge` sets the timer of its copies again.

**Breaker.** While it is closed and counts no failure, calls read only one atomic value. Every change happens under the lock.

**Share.** Each call is a node in one graph for the whole program. A call finds its own node in its context. `Do` adds an edge while it waits. A caller outside all calls has no node, so it does not use the graph.

**Shutdown.** `Pool` and `Batcher` use `Drain`. They say when work starts and ends, and when a user enters and leaves. The users are the owner itself, until `Shutdown`, and each goroutine. `Drain` waits, cancels, and knows if work was dropped or failed after the cancel. The owner itself refuses new work. `Keep` replaces a worker after a task called `Goexit`.

**Pool.** `scheduler` gives the tasks to the workers, and everything in it happens under one lock. A worker that ends a task does three things at once: it lets the next task of the key run, admits one caller that waits, and takes its next task. As in a group, a worker that takes a task while others remain first calls the next worker.

- A list has the tasks that can run. A task that waits for its key is in no list: the task before it knows it. So workers never see it.
- A map has the last task of each key in use. The last task of a key removes the key.
- A task needs a place in the queue only if no worker is free for it, or if it waits for its key.
- A task that waits leaves the queue when its context ends. It knows its number in the list, so this takes no search. It leaves a gap, and the list closes its gaps before it grows. A task that runs at once does not watch its context for this, so it costs nothing.
- `Shutdown` waits for a task that leaves in this way, until the task has its result.
- After a tiny task, the pool calls only one worker at a time, in the same way as a group.
- A worker gets its goroutine with its first task. Each second, `sweep` ends the goroutines that the pool did not need since the last time. The timer runs only while a worker sleeps. So nothing keeps a forgotten pool in memory.

A task whose context can end gets a `taskContext`. It makes a real context only if somebody asks for `Done`, or if the pool cancels the task.

**RateLimiter.** Only the first caller in the queue has a timer. The time of the next turn is a base time plus the fraction `n/count` of the period. It uses integers, so no error adds up over time. If the base time does not fit in 63 bits, only the fraction grows. A cut base time would allow every start.

## Limits that come from Go

- Nothing can stop a goroutine from the outside. So a task must watch its context.
- The compiler does not check which errors a function returns. tick uses the plain `error` type.
- A task that calls `Go` on its own full group waits until a cancel. To detect this, tick would need one more allocation for each task.

## Modules

`tickotel` and `bench` are separate modules, so that tick has no dependencies. Both use a `replace` line to find tick. A user of `tickotel` does not get that line, so its `go.mod` also requires a released version of tick. [A release](releasing.md) updates that version.
