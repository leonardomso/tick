# tick

Structured concurrency for Go: typed tasks, limits you have to choose, and panics that are never hidden.

```go
report, err := tick.Run(ctx, 8, func(g *tick.Group) (Report, error) {
	user := g.Go("load-user", loadUser) // *tick.Task[User]
	plan := g.Go("load-plan", loadPlan) // *tick.Task[Plan]

	u, err := user.Wait()
	if err != nil {
		return Report{}, err
	}
	p, err := plan.Wait()
	if err != nil {
		return Report{}, err
	}
	return build(u, p), nil
})
```

`Run` returns only after every task has ended. The first failure or panic cancels the others, and a panic comes back as a `*tick.PanicError` with the name of the task and the stack.

## Choose

| You have | Use |
|---|---|
| A few tasks that succeed or fail together | `Run` |
| Tasks that should all finish, whatever fails | `RunAll` |
| One function for each item of a slice | `Map` |
| The same for a sequence that is long, endless or slow | `Stream` |
| Several ways to get one answer | `Race` |
| A call that is sometimes slow, and safe to repeat | `Hedge` |
| A call that sometimes fails | `Retry`, with `Timeout` inside |
| A service that is down for minutes | `Breaker` |
| A service with a quota | `RateLimiter` |
| Many callers that ask for the same thing at once | `Share` |
| Many small writes or lookups | `Batcher` |
| Background jobs that outlive a request | `Pool` |
| Work that repeats | `Loop`, or `Every` at an interval |
| A need for metrics or traces | `WithHook`, or [tickotel](tickotel) for OpenTelemetry |

tick needs Go 1.27 and uses only the standard library. It is not released yet, so the API can still change.

## Read next

- `go doc -all github.com/leonardomso/tick`: the exact behavior of each function, with examples that run.
- [docs/guide.md](docs/guide.md): **combining** parts. Read it before you stack two wrappers, write a service that shuts down, or handle an error from tick.
- [docs/benchmarks.md](docs/benchmarks.md): cost of each part, next to conc, pond and `errgroup`.
- [AGENTS.md](AGENTS.md): **changing** tick itself.

[MIT license](LICENSE)
