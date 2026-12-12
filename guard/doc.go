// Package guard protects a call to a service that can be slow, busy or down. It
// also protects that service from too many calls.
//
// [Timeout], [Retry], [Hedge], [Breaker.Wrap] and [RateLimiter.Wrap] take a
// task and return a task. A task is any func(context.Context) (T, error). So
// you can combine them. From the outside to the inside, the order is Retry,
// Breaker, Hedge, RateLimiter, Timeout.
package guard
