// Package tick runs concurrent work. Each task has a type, each group has a
// limit, and a panic is never hidden.
//
// For work that ends with the call that starts it:
//
//   - [Run] starts a [Group] of tasks that succeed or fail together
//   - [RunAll] lets every task finish, and returns all the errors
//   - [Collect] runs tasks with one type of result, and returns their results
//   - [CollectAll] does the same, and keeps the error of each task
//   - [Map] calls one function for each item of a slice
//   - [ForEach] does the same without results, and [MapAll] keeps each error
//   - [ForEachIndex] does it for the numbers below n, without a slice
//   - [Stream] does the same for a sequence of any length, in order
//   - [StreamUnordered] gives each result as soon as it is ready
//   - [StreamTasks] gives the results of different tasks one by one, in order
//   - [Race] returns the first success of several tasks
//   - [Try] calls one function, and returns a panic as an error
//
// For work that repeats in a group:
//
//   - [Loop] calls a function again and again, also after a panic
//   - [Every] does the same at a fixed interval
//
// The other packages build on this one. They use its [Task], [Hook], [Limit]
// and errors:
//
//   - tick/pool runs tasks that continue after their caller returns
//   - tick/batch joins many small calls into a few large calls
//   - tick/share joins calls for the same key into one call
//   - tick/guard protects a call with a timeout, retries, a hedge, a breaker
//     or a rate limit
//
// A task is any func(context.Context) (T, error). The wrappers of tick/guard
// take a task and return a task, so you can combine them. The client example
// shows the order.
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
// [Group] after its [Run] has returned panics too.
package tick
