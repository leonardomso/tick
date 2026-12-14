// Package tick is structured concurrency for Go: goroutine groups, parallel maps and
// streams. It runs many things at the same time, without lost errors, forgotten
// goroutines or surprise crashes. Each task has a type, each group has a limit, and a
// panic comes back as an error.
//
// If you have a few tasks:
//
//   - Use [Run] if you need the results of several different tasks.
//   - Use [RunAll] if you want to see every error, and not only the first one.
//   - Use [RunJoin] if the first failure must stop the others, and you want their errors too.
//   - Use [Collect] if you find the tasks while you work.
//   - Use [CollectAll] if you do the same, but one failure must not stop the others.
//   - Use [Race] if you can get the same answer in more than one way.
//   - Use [Try] if a panic in one call must not go further.
//
// If you have many items:
//
//   - Use [Map] if you want one result for each item of a slice.
//   - Use [ForEach] if your function has no result.
//   - Use [ForEachIndex] if you want to change the items of a slice.
//   - Use [MapAll] if some items can fail, and you still want the rest.
//   - Use [Stream] if there are too many items for the memory, or if they never end.
//   - Use [StreamUnordered] if one slow item must not hold back the others.
//   - Use [StreamTasks] if you want the results of different tasks one by one, in order.
//
// If you have work that repeats in a group:
//
//   - Use [Loop] if a worker must run until the program stops, also after a panic.
//   - Use [Every] if something must happen at a fixed interval.
//
// If the work belongs to a type with a start and a stop, use [Open]. It returns a [Scope],
// a group that lives in a struct. End it with [Scope.Close], or with [Scope.Drain] if the
// program must stop in time.
//
// If you have a service, see the other packages. They use the [Task], [Hook], [Limit]
// and errors of this one:
//
//   - [github.com/leonardomso/tick/pool] for work that continues after its caller returns
//   - [github.com/leonardomso/tick/batch] to join many small calls into a few large calls
//   - [github.com/leonardomso/tick/share] to join calls for the same key into one call
//   - [github.com/leonardomso/tick/guard] to protect a call with a timeout, retries, a
//     hedge, a breaker or a rate limit
//
// A task is any func(context.Context) (T, error). The wrappers of guard take a task
// and return a task, so you can combine them. The client example shows the order.
//
// # Names
//
// The name of a task appears in a [PanicError] and in the [Hook]. tick returns
// an ordinary error without changes. It does not add the name of the task or
// the index of the item. So the task must add the details that the reader of
// the error needs.
//
// # Cancellation
//
// Go cannot stop a goroutine from the outside. tick cancels the context of a
// task, and then waits for the task. If a task ignores its context, its caller
// waits longer. After 10 seconds, the [Hook] or the log gets the name of that task.
//
// # Limits
//
// A task holds a slot of its group until it returns. [Group.Go] blocks while
// all slots are taken. So give the group one slot for each task that runs until
// the end of the context.
//
// [PerCPU] is a limit for tasks that compute, and [NoLimit] removes the limit.
//
// A task that calls Go on its own full group waits for the slot that it holds.
// Call [Run] inside the task instead. The nested work then has its own limit.
//
// # Misuse
//
// A setting that can never work, such as a limit below 1, panics. The use of a
// [Group] after its [Run] has returned panics too. A [Scope] is different: [Scope.Go] after
// [Scope.Close] or [Scope.Drain] returns a task with an error, because the two can come at
// the same time.
package tick
