// Package guard has retry, timeout, hedge, circuit breaker and rate limiter. They protect
// a call to a service that can be slow, busy or down. They also protect that service from
// too many calls.
//
//   - Use [Timeout] if a call can take forever.
//   - Use [Retry] if a call fails now and then, and the next one works.
//   - Use [Hedge] if most calls are fast, and a few are very slow.
//   - Use a [Breaker] if the service can be down for minutes.
//   - Use a [RateLimiter] if the service allows only some calls each second.
//
// [Timeout], [Retry], [Hedge], [Breaker.Wrap] and [RateLimiter.Wrap] take a
// task and return a task. A task is any func(context.Context) (T, error). So
// you can combine them. From the outside to the inside, the order is Retry,
// Breaker, Hedge, RateLimiter, Timeout.
package guard
