// Package tick provides structured concurrency with typed tasks, required
// limits, and panics that are never hidden.
//
// For work that ends with the call that starts it:
//
//   - [Run] starts a [Group] of tasks that succeed or fail together
//   - [RunAll] lets every task finish and returns all the errors
//   - [Map] calls one function for each item of a slice
//   - [Stream] does the same for a sequence of any length, in order
//   - [Race] returns the first success of several tasks
//
// For work that lives longer:
//
//   - [Loop] and [Every] repeat a function in a group, also after a panic
//   - [Pool] runs tasks from a bounded queue
//   - [Batcher] joins many small calls into few large ones
//   - [Share] joins calls for the same key into one
//
// A task is any func(context.Context) (T, error). [Timeout], [Retry], [Hedge],
// [Breaker.Wrap] and [RateLimiter.Wrap] take a task and return the same shape,
// so they can be combined. The client example shows the order.
//
// # Names
//
// Names appear in a [PanicError] and reach the [Hook]. An ordinary error is
// returned as the task made it, without the name or the index of the item, so
// the task should add what the reader of the error needs.
//
// # Cancellation
//
// A goroutine cannot be stopped from outside. tick cancels the context of a
// task and then waits for it, so a task that ignores its context delays the
// function that waits for it.
//
// # Limits
//
// A task holds a slot of its group until it returns. [Group.Go] blocks while
// all slots are taken, so a group with tasks that run until the end of the
// context needs a slot for each of them, or Go waits until that end.
//
// For the same reason a task that calls Go on its own full group waits for the
// slot that it holds. Call [Run] inside the task instead, so that nested work
// has its own limit.
//
// # Misuse
//
// A setting that can never work, such as a limit below 1, panics. So does the
// use of a [Group] after its [Run] has returned.
package tick
