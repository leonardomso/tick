# tick

Concurrency in which every piece of work has an owner that waits for it.

## Language

### Work

**Task**:
A function that takes a context and returns a value and an error, once it has been started.
_Avoid_: Job, future, promise, unit of work

**Item**:
One input of work that repeats the same function, such as one element of a slice. An item has an index.
_Avoid_: Element, entry, record

**Call**:
One run of a function on behalf of one or more callers. Several callers can share one call.
_Avoid_: Request, invocation, execution

**Result**:
How the work for one item or one task ended: its value, or its error.
_Avoid_: Outcome, response, output

**Copy**:
One of several runs of the same work, of which only the first success counts.
_Avoid_: Replica, duplicate, clone

**Wrapper**:
Something that takes a function and returns a function of the same form, with one protection added. Neither of them has started, so neither is a task.
_Avoid_: Middleware, decorator, interceptor

### Ownership

**Owner**:
Whoever must wait for the end of work: the caller of a function, or the holder of a pool or a batcher.
_Avoid_: Parent, supervisor

**Group**:
Tasks that start together, end together, and succeed or fail as one.
_Avoid_: Nursery, wait group

**Scope**:
A group whose owner is a value, such as a client with a start and a stop, and not a function. Its owner must close it.
_Avoid_: Supervisor, lifecycle

**Body**:
The function that starts the tasks of a group. It belongs to the group, so a cancel of the group also asks the body to stop.
_Avoid_: Main task, root

**Producer**:
What takes the items of a stream from their source, one by one.
_Avoid_: Feeder, source, publisher

**Reader**:
The code that ranges over a stream and takes its results one by one.
_Avoid_: Consumer, subscriber

**Cleanup**:
Work that runs after all tasks of a group have ended, whatever happened to them.
_Avoid_: Finalizer, teardown

**Pool**:
A limited number of workers with a bounded queue, for tasks that outlive the caller that started them.
_Avoid_: Executor, worker group

**Key**:
The value that says which tasks of a pool belong together, such as the number of an order. Tasks of one key run one after another. For a share, it is the value that says which calls are the same.
_Avoid_: Partition, shard

**Batcher**:
Something that gathers items from separate callers into one batch, which one call handles.
_Avoid_: Aggregator, buffer

**Share**:
Something that lets callers who ask for the same key at the same time wait for one call. It keeps no result.
_Avoid_: Cache, singleflight

**Shutdown**:
The end of a pool or a batcher: nothing new is accepted, and what was accepted is finished.
_Avoid_: Close, stop

**Drain**:
The end of a pool or a scope that cancels nothing. If it has no more time, it returns, and the tasks go on.
_Avoid_: Flush, graceful stop

### Limits

**Limit**:
The largest number of tasks that run at the same time. "No limit" means that all tasks can run at once.
_Avoid_: Concurrency, parallelism, size

**Slot**:
One place under a limit. A task holds it until it returns.
_Avoid_: Token, permit

**Place**:
Room for one waiting task in the queue of a pool. A task gives it back when a worker takes the task.
_Avoid_: Slot, seat

**Turn**:
Permission to start under a rate limit. Unlike a slot, it is not given back.
_Avoid_: Token, permit

**Trial**:
A call that an open breaker lets pass after its cooldown, to see if the service works again.
_Avoid_: Probe, half-open call

### Endings

**Failure**:
A task that returned an error, panicked or ended its goroutine.
_Avoid_: Crash, fault

**Panic**:
A bug in a task. It is never treated as an expected failure.
_Avoid_: Exception

**Cancel**:
The end of a context while work still depends on it. It asks the work to stop, and cannot force it.
_Avoid_: Kill, abort, interrupt

**Cut**:
Work that a cancel reached before it was complete. Work that finished in spite of a cancel was not cut.
_Avoid_: Interrupted, partial

**Not started**:
Work of which no part ran, so that it is safe to try again.
_Avoid_: Skipped, dropped, rejected

**Refusal**:
The reason for work that was not started although its context had not ended, such as a full pool or an open breaker.
_Avoid_: Rejection, denial

**Lost error**:
The error of a task that was dropped before anybody read it.
_Avoid_: Unhandled error, ignored error, swallowed error

**Stuck**:
A task that still runs a long time after its cancel, while its owner waits for it. It does not end because it ignores its context.
_Avoid_: Hung, blocked, leaked, zombie

### Observation

**Hook**:
A set of callbacks that sees tasks start, end, panic and get stuck.
_Avoid_: Listener, observer, middleware

**Report**:
A fact handed to the hook, or else to the log, because no caller is certain to see it. It is a panic, a lost error or a stuck task.
_Avoid_: Alert, notification
