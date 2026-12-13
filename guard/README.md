# guard

Package `guard` has retry, timeout, hedge, circuit breaker and rate limiter. They protect a call to a service that can be slow, busy or down. They also protect that service from too many calls.

## At a glance

- Use [`guard.Timeout`](#timeout) if a call can take forever.
- Use [`guard.Retry`](#retry) if a call fails now and then, and the next one works.
- Use [`guard.Hedge`](#hedge) if most calls are fast, and a few are very slow.
- Use [`guard.Breaker`](#breaker) if the service can be down for minutes.
- Use [`Breaker.State`](#see-the-state-of-a-breaker) if a health check must know that the service is down.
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

These five are wrappers. A wrapper takes a function and returns a function of the same type, `func(context.Context) (T, error)`. So you can put one wrapper around another.

## Put the wrappers in this order

```go
call := guard.Timeout(2*time.Second, fetch)       // one deadline per request
call = limiter.Wrap(call)                         // one turn per request
call = guard.Hedge(300*time.Millisecond, 2, call) // a second copy if slow
call = breaker.Wrap(call)                         // one result for both copies
call = guard.Retry(policy, call)                  // asks the breaker each time

answer, err := call(ctx)
```

The last line is the outside. Use only the wrappers that you need, but keep their order. The [guide](../docs/guide.md#put-wrappers-in-the-correct-order) gives the reason for each pair.

## Timeout

A server accepts your connection and then says nothing. Without a timeout, your code waits for minutes, or forever. Use `Timeout` for each call over the network.

```go
loadInTime := guard.Timeout(2*time.Second, load)

answer, err := loadInTime(ctx)
```

- The error matches `context.DeadlineExceeded`.
- The time can be a result, as in `time.Until(deadline)`. If it is 0 or below, the context of your function has already ended.
- `Timeout` waits until your function returns. A function that ignores its context runs longer than the timeout. `Timeout` does not report it. Only the group around it reports its own task, after a cancel.

Reference: [`guard.Timeout`](https://pkg.go.dev/github.com/leonardomso/tick/guard#Timeout)

## Retry

A service restarts, and your call fails in that second. One second later it works again. `Retry` waits a little and calls again. Use it only if the call is safe to repeat.

```go
policy := guard.RetryPolicy{
	Attempts: 5,
	Backoff:  tick.Backoff{Min: 10 * time.Millisecond, Max: time.Second},
}
loadWithRetry := guard.Retry(policy, load)

answer, err := loadWithRetry(ctx)
```

| Setting | Meaning |
|---|---|
| `Attempts` | The largest number of calls, with the first one. Minimum 1 |
| `Backoff` | [The wait between calls](../README.md#choose-the-wait-between-attempts). Its `Min` must be set if `Attempts` is above 1, because calls without a wait can overload the service |
| `RetryIf` | Returns true if the error is worth another call. Without it, each error is |
| `Delay` | [The wait that the service asks for](#wait-as-long-as-the-service-asks). It gets the number of calls so far, and the last error. Without it, or with 0, `Backoff` gives the wait |

Some errors do not change, such as "not found". Another call only costs time. Tell `Retry` with `RetryIf`:

```go
canChange := func(err error) bool {
	return !errors.Is(err, errNotFound)
}
policy := guard.RetryPolicy{
	Attempts: 5,
	Backoff:  tick.Backoff{Min: 50 * time.Millisecond, Max: time.Second},
	RetryIf:  canChange,
}
```

- If all the calls fail, you get the error of the last one.
- `Retry` stops when its context ends, also during a wait.
- `Retry` never repeats a panic, because a panic is a bug.

### Wait as long as the service asks

The service answers "busy, come back in 30 seconds", as HTTP does with `Retry-After`. A call before that time is a waste. Take the time out of the error, and return it from `Delay`:

```go
askedWait := func(_ int, err error) time.Duration {
	if busy, ok := errors.AsType[busyError](err); ok {
		return busy.retryAfter
	}
	return 0 // Backoff gives the wait
}
policy := guard.RetryPolicy{
	Attempts: 5,
	Backoff:  tick.Backoff{Min: 50 * time.Millisecond, Max: time.Second},
	Delay:    askedWait,
}
```

`Retry` waits exactly that long, also if it is longer than the `Max` of `Backoff`. If the answer can be very long, limit it in your function.

Reference: [`guard.Retry`](https://pkg.go.dev/github.com/leonardomso/tick/guard#Retry), [`guard.RetryPolicy`](https://pkg.go.dev/github.com/leonardomso/tick/guard#RetryPolicy)

## Hedge

Most answers come in 20 ms, but one in a hundred needs 2 seconds. A page with many calls meets such a slow one often. `Hedge` sends a second copy if the first one is late, and uses the first answer.

Use it only if two copies can run at the same time without harm. A read is a good example. A payment is not.

```go
lookUpFast := guard.Hedge(20*time.Millisecond, 2, lookUp)

answer, err := lookUpFast(ctx)
```

The first argument is the delay before the next copy starts. Set it to the time in which 95% of the calls end, so that only about 5% get a second copy. The second argument is the largest number of calls.

- The first success wins. `Hedge` cancels the other copies and waits for them.
- A failure does not start a copy. Use `Retry` for failures.
- If all the copies fail, you get all their errors, joined.
- A panic before a success cancels the other copies, and you get the panic.
- The first copy runs on your goroutine. So a fast call starts no goroutine.
- If a copy ignores the cancel, the hook or the log gets the name `Hedge`. The [guide](../docs/guide.md#find-each-stuck-task) explains these reports.

Reference: [`guard.Hedge`](https://pkg.go.dev/github.com/leonardomso/tick/guard#Hedge)

## Breaker

The service is down. Each of your requests still calls it, waits for the timeout, and then fails. Your users wait for nothing, and the service cannot recover under all these calls. A `Breaker` notices this and fails at once, until the service works again.

```go
breaker := guard.NewBreaker(guard.BreakerPolicy{
	Failures: 2,
	Cooldown: time.Minute,
})
loadSafely := breaker.Wrap(load)

for range 3 {
	_, err := loadSafely(ctx)
	if errors.Is(err, guard.ErrBreakerOpen) {
		fmt.Println("the service is down, try again later")
		continue
	}
	fmt.Println("failed:", err)
}
```

1. The breaker is closed, and calls pass.
2. After `Failures` failures in a row it opens. It refuses each call with `ErrBreakerOpen`, without running it.
3. After `Cooldown` it lets one trial call pass. A success closes the breaker, or `Successes` of them in a row. A failure opens it again.

| Setting | Meaning |
|---|---|
| `Failures` | The number of failures in a row that open the breaker. Minimum 1 |
| `Cooldown` | How long it stays open before the trial call. It must be above 0 |
| `FailIf` | Returns true if the error is a failure of the service. Without it, each error is |
| `Successes` | The number of trial calls in a row that must succeed. They run one after the other. 0 means 1 |
| `OnChange` | [Gets each change](#see-the-state-of-a-breaker) of the state |

An answer such as "not found" shows that the service works. It must not open the breaker, so set `FailIf`:

```go
serviceFailed := func(err error) bool {
	return !errors.Is(err, errNotFound)
}
breaker := guard.NewBreaker(guard.BreakerPolicy{
	Failures: 2,
	Cooldown: 30 * time.Second,
	FailIf:   serviceFailed,
})
```

| The call | Counts as |
|---|---|
| Succeeded, or `FailIf` returned false | A success. The count of failures starts again at 0 |
| Failed, also because of a `Timeout` inside the breaker | A failure |
| Panicked | A failure, whatever `FailIf` says |
| Was canceled by its caller, or never started | Nothing |

Create one `Breaker` for each service, when the program starts. A new one for each request never opens. Wrap all the calls to that service with it, also if their results have different types.

### See the state of a breaker

Your users see errors, and you want to know if the breaker is open. Write each change to your log with `OnChange`, and ask for the `State` in your health check:

```go
logChange := func(from, to guard.BreakerState) {
	fmt.Println("the breaker was", from, "and is", to)
}
breaker := guard.NewBreaker(guard.BreakerPolicy{
	Failures:  2,
	Cooldown:  time.Minute,
	Successes: 3, // three good trials in a row close it
	OnChange:  logChange,
})
```

| State | `String` | Calls |
|---|---|---|
| [`BreakerClosed`](https://pkg.go.dev/github.com/leonardomso/tick/guard#BreakerClosed) | `closed` | Pass |
| [`BreakerOpen`](https://pkg.go.dev/github.com/leonardomso/tick/guard#BreakerOpen) | `open` | Are refused. After the cooldown, the next one is a trial |
| [`BreakerTrial`](https://pkg.go.dev/github.com/leonardomso/tick/guard#BreakerTrial) | `trial` | Pass one at a time, and the others are refused |

- `OnChange` gets the changes one at a time, in order. One of the calls waits for it, so it must not block.
- A breaker stays open until the next call comes, also after the cooldown.
- Do not use `State` to decide if a call may run. The answer can be old at once. `Wrap` and `Allow` decide it.

Reference: [`guard.BreakerState`](https://pkg.go.dev/github.com/leonardomso/tick/guard#BreakerState), [`BreakerState.String`](https://pkg.go.dev/github.com/leonardomso/tick/guard#BreakerState.String), [`Breaker.State`](https://pkg.go.dev/github.com/leonardomso/tick/guard#Breaker.State)

### Use a breaker without a wrapper

`Wrap` needs a function. The rows of a query come one by one, and a middleware gets its answer in another function. Then ask with `Allow`, and tell the breaker the end with `Record`:

```go
readRows := func(ctx context.Context) error {
	call, err := breaker.Allow(ctx)
	if err != nil {
		return err // the service is down
	}
	result := errors.New("the rows did not end") // also after a panic
	defer func() {
		call.Record(result)
	}()

	for range 3 {
		row, err := readRow(ctx)
		if err != nil {
			result = err
			return err
		}
		fmt.Println(row)
	}
	result = nil
	return nil
}
```

Call `Record` once for each `Allow`, also if the work succeeded. A second call does nothing. If you forget it after a trial call, the breaker waits for one `Cooldown` and then tries another call.

Reference: [`Breaker.Allow`](https://pkg.go.dev/github.com/leonardomso/tick/guard#Breaker.Allow), [`guard.BreakerCall`](https://pkg.go.dev/github.com/leonardomso/tick/guard#BreakerCall), [`BreakerCall.Record`](https://pkg.go.dev/github.com/leonardomso/tick/guard#BreakerCall.Record)

Reference: [`guard.Breaker`](https://pkg.go.dev/github.com/leonardomso/tick/guard#Breaker), [`guard.NewBreaker`](https://pkg.go.dev/github.com/leonardomso/tick/guard#NewBreaker), [`guard.BreakerPolicy`](https://pkg.go.dev/github.com/leonardomso/tick/guard#BreakerPolicy), [`Breaker.Wrap`](https://pkg.go.dev/github.com/leonardomso/tick/guard#Breaker.Wrap)

## RateLimiter

An API allows 100 calls each second. The call number 101 gets an error, or your account is blocked. A `RateLimiter` makes each call wait for its turn, so you stay below the quota.

```go
// 100 calls in each second, spread evenly.
limiter := guard.NewRateLimiter(guard.RatePolicy{
	Count: 100,
	Per:   time.Second,
	Burst: 1,
})
sendInTurn := limiter.Wrap(send)

answer, err := sendInTurn(ctx)
```

| Setting | Meaning |
|---|---|
| `Count` | The number of starts in each period. Minimum 1 |
| `Per` | The period, such as `time.Second` |
| `Burst` | The number of starts that can happen at once after a quiet time. 1 spreads the starts evenly. Minimum 1 |

The burst comes on top of the rate: at most `Count + Burst - 1` calls start in one period. For a strict quota, keep this sum within it.

### Wait for a turn without a wrapper

`Wrap` needs a function. In a loop you often have none. Then call `Wait` before each step:

```go
for page := range 3 {
	if err := limiter.Wait(ctx); err != nil {
		return err
	}
	fmt.Println("read page", page)
}
```

`Wait` returns nil when it is your turn. It returns an error if the context ends first, and the error matches `ErrNotStarted`.

### What both of them do

- Callers get their turns in the order in which they arrive.
- If the deadline of a caller comes before its turn, the call fails at once and takes no turn.
- `Wait` and `Wrap` of one limiter share its turns. So create one limiter for each service, when the program starts.
- It limits how often calls start. To limit how many run at the same time, use the limit of `tick.Run` or the workers of a pool.
- It works in one process. Two copies of your program have two limiters.

Reference: [`guard.NewRateLimiter`](https://pkg.go.dev/github.com/leonardomso/tick/guard#NewRateLimiter), [`guard.RatePolicy`](https://pkg.go.dev/github.com/leonardomso/tick/guard#RatePolicy), [`guard.RateLimiter`](https://pkg.go.dev/github.com/leonardomso/tick/guard#RateLimiter), [`RateLimiter.Wrap`](https://pkg.go.dev/github.com/leonardomso/tick/guard#RateLimiter.Wrap), [`RateLimiter.Wait`](https://pkg.go.dev/github.com/leonardomso/tick/guard#RateLimiter.Wait)

## Errors

| Error | Meaning |
|---|---|
| [`guard.ErrBreakerOpen`](https://pkg.go.dev/github.com/leonardomso/tick/guard#ErrBreakerOpen) | The breaker refused the call |
| [`tick.ErrNotStarted`](https://pkg.go.dev/github.com/leonardomso/tick#ErrNotStarted) | Your function never ran, so it is safe to try again |
| `context.DeadlineExceeded` | `Timeout` ended the call, or the turn of a rate limiter came too late |

A setting that cannot work, such as 0 attempts or a nil function, panics when you create the wrapper. A time from 1 to 999 nanoseconds panics too, because its unit is missing: `Cooldown: 30` is 30 nanoseconds, and not 30 seconds.

## Read next

- [Reference](https://pkg.go.dev/github.com/leonardomso/tick/guard): the exact behavior of each name.
- [Guide](../docs/guide.md): how to combine the wrappers with the other parts.
