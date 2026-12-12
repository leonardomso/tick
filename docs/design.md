# Design

## Goal

A package like [conc](https://github.com/sourcegraph/conc), with the features it lacks. It should make concurrent Go code safer, typed from start to finish, and easy to compose, while still reading as normal Go.

## Decided

- The package is named `tick`, is written in Go, and stands alone.
- It handles concurrency in the way conc does, plus what conc does not offer.
- Effect (TypeScript) is an inspiration for type safety and composition. tick is not a port of Effect and has no chained `pipe` or `flatMap` style.

Everything below is proposed.

## What it adds

| Problem with conc or pond | What tick does | Evidence |
|---|---|---|
| A panic stays hidden until `Wait` (conc), or forever if the `Task` is ignored (pond) | Cancels the sibling tasks at once and returns a `PanicError` with the task name and stack | Prototype |
| `Go` on a full pool stays blocked after a cancel, and the task still runs (conc) | `Go` returns at once and the task never starts | Prototype |
| One result type for each pool | Each task has its own result type | Prototype |
| Limits are optional | The caller must choose a limit | Prototype |
| A loop that panics stays dead | `Loop` restarts it with a backoff, and gives up after too many panics | To build |
| No queue (conc), or an unlimited one by default (pond) | `Pool` has a bounded queue and a clear drain on shutdown | To build |
| Batching is written by hand | `Batcher` joins many small calls into one | To build |
| No names, metrics or traces | Each task has a name and can be observed through a hook | To build |

## API sketch

### Group: start, wait, done

```go
report, err := tick.Run(ctx, tick.Limit(8), func(g *tick.Group) (Report, error) {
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

`Group.Go` is a generic method, which needs Go 1.27. Methods of interfaces cannot have type parameters, so `Group` is a concrete type.

Rules:

1. `Run` returns only after every task it started has finished.
2. The first failure or panic cancels the context of the group, and is the cause that `Run` returns.
3. When the parent context ends, `Go` returns at once with a task that already holds the error.
4. A failure, a panic and a cancel can be told apart with `errors.Is` and `errors.As`.
5. Cleanup registered on the group runs after the tasks end, in reverse order, even after a failure.

### Composition

A task is any `func(context.Context) (T, error)`. A wrapper takes one and returns the same shape, so wrappers stack:

```go
tick.Retry(policy, tick.Timeout(2*time.Second, loadUser))
```

### Long-lived work

```go
tick.Loop(g, "writer", restartPolicy, writeOnce)
pool := tick.NewPool("callbacks", tick.Workers(8), tick.Queue(1000))
batch := tick.NewBatcher(saveMany, tick.MaxSize(500), tick.MaxWait(2*time.Millisecond))
```

## Limits that Go sets

- A goroutine cannot be stopped from outside. A task must watch its context.
- The compiler does not check which errors a function returns. tick keeps the plain `error` type.
- A task that starts another task in the same full group and waits for it will deadlock. conc has the same problem. Nested work opens its own group; document and test this, and detect it if that is cheap.

## Known gaps in the prototype

The prototype in [research/prototype_test.go.txt](research/prototype_test.go.txt) shows that the shape compiles and that the four behaviors marked "Prototype" work. It is not a base to ship. It does not handle:

- a panic in the function passed to `Run`, which skips the wait for the tasks
- a task that calls `runtime.Goexit`, which looks like a success with a zero value
- `Go` called after `Run` has returned
- a limit below 1
- more than one failure: only the first is returned

## Build order

1. `Run`, `Group`, `Task` and `PanicError`.
2. Helpers on top: typed parallel map, `Timeout`, `Retry`.
3. `Loop` and `Pool`.
4. `Batcher`, and the hook for metrics and traces.

Each step has its tests, its benchmarks against conc, pond, `errgroup` and plain `go`, and its documentation.

## Open questions

Each has a recommendation.

1. **Module path.** Recommended: `github.com/leonardomso/tick`. It is hard to change after a release.
2. **License and visibility.** Recommended: MIT, private until step 1 is done.
3. **Oldest Go version.** Recommended: 1.27, because typed tasks on one group need generic methods.
4. **Does a failed task always fail the group?** Recommended: yes by default, with an option to collect every error instead.
5. **Task names.** Recommended: required, since they make panics and metrics readable. The cost is one more argument on each call.
6. **How `Wait` reports an error.** Recommended: `(T, error)`, as in normal Go. The other choice is a `Wait` that returns only the value and ends the function passed to `Run` on failure: shorter, but hidden control flow.
7. **Retry.** Recommended: a small one of our own, to keep the core free of dependencies. The other choice is to wrap [failsafe-go](https://github.com/failsafe-go/failsafe-go).
8. **Metrics and traces.** Recommended: one hook interface in the core, with an OpenTelemetry adapter as a separate module.
