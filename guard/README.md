# guard

Package `guard` protects a call to a service that can be slow, busy or down. It also protects that service from too many calls.

## At a glance

- Use [`guard.Timeout`](#timeout) if a call can take forever.
- Use [`guard.Retry`](#retry) if a call fails now and then, and the next one works.
- Use [`guard.Hedge`](#hedge) if most calls are fast, and a few are very slow.
- Use [`guard.Breaker`](#breaker) if the service can be down for minutes.
- Use [`guard.RateLimiter`](#ratelimiter) if the service allows only some calls each second.
- Use several of them [in this order](#put-the-wrappers-in-this-order).

## Why you need it

You call a payment service. On most days it works. Then one day it hangs, and all your requests hang with it. You add retries, and now you send three times as many calls to a service that is already down.

A call over the network fails in different ways, and each way needs a different answer:

| What goes wrong | What to use | What it does |
|---|---|---|
| The call never ends | [`Timeout`](#timeout) | Ends the context of the call after a time |
| The call fails, but the next one works | [`Retry`](#retry) | Calls again, after a wait |
| A few calls are much slower than the others | [`Hedge`](#hedge) | Starts a second copy, and uses the first answer |
| The service is down for minutes | [`Breaker`](#breaker) | Refuses calls for some time, so that the service can recover |
| The service allows only some calls each second | [`RateLimiter`](#ratelimiter) | Makes each call wait for its turn |

These five are wrappers. A wrapper takes a task and returns a task of the same type, `func(context.Context) (T, error)`. So you can put one wrapper around another.

## Put the wrappers in this order

```go
call := guard.Timeout(2*time.Second, fetch)       // each request has its own deadline
call = limiter.Wrap(call)                         // each request takes a turn
call = guard.Hedge(300*time.Millisecond, 2, call) // a slow request gets a second copy
call = breaker.Wrap(call)                         // both copies count as one result
call = guard.Retry(policy, call)                  // each attempt asks the breaker
```

The last line is the outside. Use only the wrappers that you need, but keep their order. The [guide](../docs/guide.md#put-wrappers-in-the-correct-order) gives the reason for each pair.

## Timeout

A server accepts your connection and then says nothing. Without a timeout, your code waits for minutes, or forever. Use `Timeout` for each call over the network.

```go
v, err := guard.Retry(policy, guard.Timeout(2*time.Second, load))(context.Background())
```

- The error matches `context.DeadlineExceeded`.
- `Timeout` waits until your function returns. A function that ignores its context runs longer than the timeout. `Timeout` does not report it. Only the group around it reports its own task, after a cancel.

Reference: [`guard.Timeout`](https://pkg.go.dev/github.com/leonardomso/tick/guard#Timeout)

## Retry

A service restarts, and your call fails in that second. One second later it works again. `Retry` waits a little and calls again. Use it only if the call is safe to repeat.

```go
policy := guard.RetryPolicy{Attempts: 5, Backoff: tick.Backoff{Min: time.Millisecond, Max: time.Second}}
```

| Setting | Meaning |
|---|---|
| `Attempts` | The largest number of calls, with the first one. Minimum 1 |
| `Backoff` | The wait between calls. It starts at `Min` and doubles up to `Max`, with a random part |
| `RetryIf` | Returns true if the error is worth another call. Without it, each error is |

- Set `RetryIf` to stop for errors that will not change, such as "not found".
- `Retry` never repeats a panic, because a panic is a bug.

Reference: [`guard.Retry`](https://pkg.go.dev/github.com/leonardomso/tick/guard#Retry), [`guard.RetryPolicy`](https://pkg.go.dev/github.com/leonardomso/tick/guard#RetryPolicy)

## Hedge

Most answers come in 20 ms, but one in a hundred needs 2 seconds. A page with many calls meets such a slow one often. `Hedge` sends a second copy if the first one is late, and uses the first answer.

Use it only if two copies can run at the same time without harm. A read is a good example. A payment is not.

```go
answer, err := guard.Hedge(time.Millisecond, 2, lookup)(context.Background())
```

The first argument is the delay before the next copy starts. Set it to the time in which 95% of the calls end, so that only about 5% get a second copy. The second argument is the largest number of calls.

- The first success wins. `Hedge` cancels the other copies and waits for them.
- A failure does not start a copy. Use `Retry` for failures.
- If a copy ignores the cancel, the hook or the log gets the name `Hedge`. The [guide](../docs/guide.md#find-each-stuck-task) explains these reports.

Reference: [`guard.Hedge`](https://pkg.go.dev/github.com/leonardomso/tick/guard#Hedge)

## Breaker

The service is down. Each of your requests still calls it, waits for the timeout, and then fails. Your users wait for nothing, and the service cannot recover under all these calls. A `Breaker` notices this and fails at once, until the service works again.

```go
b := guard.NewBreaker(guard.BreakerPolicy{Failures: 2, Cooldown: time.Minute})
flaky := b.Wrap(func(context.Context) (string, error) { return "", errors.New("unreachable") })
```

1. The breaker is closed, and calls pass.
2. After `Failures` failures in a row it opens. It refuses each call with `ErrBreakerOpen`, without running it.
3. After `Cooldown` it lets one trial call pass. A success closes the breaker. A failure opens it again.

- Create one `Breaker` for each service, when the program starts. A new one for each request never opens.
- Set `FailIf` so that only problems of the service count. An answer such as "not found" shows that the service works.
- A call that its caller canceled does not count.

Reference: [`guard.NewBreaker`](https://pkg.go.dev/github.com/leonardomso/tick/guard#NewBreaker), [`guard.BreakerPolicy`](https://pkg.go.dev/github.com/leonardomso/tick/guard#BreakerPolicy), [`Breaker.Wrap`](https://pkg.go.dev/github.com/leonardomso/tick/guard#Breaker.Wrap)

## RateLimiter

An API allows 100 calls each second. The call number 101 gets an error, or your account is blocked. A `RateLimiter` makes each call wait for its turn, so you stay below the quota.

```go
limiter := guard.NewRateLimiter(2, 100*time.Millisecond, 2)
send := limiter.Wrap(func(context.Context) (string, error) { return "sent", nil })
```

The arguments are the number of starts, the period, and the burst. The burst is the number of starts that can happen at once after a quiet time. A burst of 1 spreads the starts evenly.

The burst comes on top of the rate: at most `count + burst - 1` calls start in one period. For a strict quota, keep this sum within it.

- Callers get their turns in the order in which they arrive.
- If the deadline of a caller comes before its turn, the call fails at once and takes no turn.
- It limits how often calls start. To limit how many run at the same time, use the limit of `tick.Run` or the workers of a pool.
- It works in one process. Two copies of your program have two limiters.

Reference: [`guard.NewRateLimiter`](https://pkg.go.dev/github.com/leonardomso/tick/guard#NewRateLimiter), [`RateLimiter.Wrap`](https://pkg.go.dev/github.com/leonardomso/tick/guard#RateLimiter.Wrap)

## Errors

| Error | Meaning |
|---|---|
| [`guard.ErrBreakerOpen`](https://pkg.go.dev/github.com/leonardomso/tick/guard#ErrBreakerOpen) | The breaker refused the call |
| [`tick.ErrNotStarted`](https://pkg.go.dev/github.com/leonardomso/tick#ErrNotStarted) | Your function never ran, so it is safe to try again |
| `context.DeadlineExceeded` | `Timeout` ended the call, or the turn of a rate limiter came too late |

A setting that cannot work, such as 0 attempts, panics when you create the wrapper.

## Read next

- [Reference](https://pkg.go.dev/github.com/leonardomso/tick/guard): the exact behavior of each name.
- [Guide](../docs/guide.md): how to combine the wrappers with the other parts.
