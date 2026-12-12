# Research: conc, pond and Effect

This file has the facts behind the design of tick. Use it before you write something about conc, pond or Effect.

- **Date**: 2026-12-12.
- **Method**: we read the source and ran tests, with Go 1.27.5 on a Linux machine with 4 virtual CPUs.
- **Versions**: conc at `5f936abd7ae8`, pond v2.7.3.
- **Code**: [research/conc_pond_test.go.txt](research/conc_pond_test.go.txt). To run it, change the end of the name to `.go` and put it in a module that requires both packages.

## conc and pond compared

| | [conc](https://github.com/sourcegraph/conc) | [pond](https://github.com/alitto/pond) |
|---|---|---|
| Built for | Work that starts and ends in one call | A pool that lives as long as the program |
| Queue | None. `Go` waits when the pool is full | Yes, unlimited by default |
| When full | Always waits | Waits. An option makes it refuse |
| Panic | `Wait` raises it again. Only the first one is kept | Becomes an error on the returned `Task` |
| Errors | All joined, or only the first | Only the first, per group |
| Cancel on first error | Optional | Automatic in groups |
| Results in order | Yes, plus ordered streams and parallel map | Yes, in groups |
| Live counts, change of size, pools inside pools | No | Yes |
| Maintenance | Last code change January 2024, latest tag v0.3.0 | Active, last change October 2026 |

## Behavior that a test confirmed

- **pond can hide a panic.** If the `Task` from `Submit` is ignored, pond logs nothing. Only `FailedTasks` goes up.
- **conc reports a panic late.** You learn about it only in `Wait`.
- **conc ignores a cancel when full.** On a `ContextPool` at its limit, `Go` continues to wait after a cancel, and the task still runs.
- **pond's `Stop` cancels nothing.** It runs the whole queue, then cancels the context of the pool.

We read the next fact in the source but did not test it. When the queue of pond is full, the caller waits on the context of the pool. So a caller cannot cancel its own wait.

## Benchmarks

The cost of one task with almost no work. These are the results of three runs, and they change much between runs.

| Method | Time | Allocations |
|---|---|---|
| pond `Go`, 16 workers, queue of 1024 | 89-113 ns | 0 |
| conc pool, limit 16 | 344-430 ns | 0 |
| `errgroup`, limit 16 | 567-631 ns | 1 |
| plain `go` with a `sync.WaitGroup` | 650-768 ns | 1 |
| conc `WaitGroup` | 600-1014 ns | 1 |
| pond `Submit`, 16 workers, queue of 1024 | 861-945 ns | 6 |

The cost to start 8 tasks and wait for them:

| Method | Time | Allocations |
|---|---|---|
| conc `WaitGroup` | 2.3-2.6 us | 9 |
| conc pool, limit 4 | 4.0-4.3 us | 11 |
| pond group | 6.8-7.1 us | 45 |

The cost of five steps that depend on each other. This shows the price of the chained style of Effect:

| Method | Time | Allocations |
|---|---|---|
| Plain calls | 10-11 ns | 0 |
| Lazy chained values (`FlatMap`) | 246-265 ns | 9 |

A call to a network or a database usually costs much more than all of these. The main gain of tick is fewer bugs. Batches can also make a program faster.

## Ideas from Effect

| Idea in [Effect](https://effect.website/docs/) | In tick |
|---|---|
| A child task ends before its parent | Yes: `Run` waits for each task |
| Expected errors, bugs and cancels are different ([Cause](https://effect.website/docs/data-types/cause/)) | Yes, with `errors.Is` and `errors.AsType` |
| A limit option on each function that starts tasks | Yes, and it is required |
| Finalizers that always run ([Scope](https://effect.website/docs/resource-management/scope/)) | Yes: `Group.Cleanup`, in reverse order |
| Composable retry [schedules](https://effect.website/docs/scheduling/introduction/) | Yes, but small: `Backoff` |
| Automatic batching of calls | Yes: `batch.Batcher` |
| Stop a task from the outside | Not possible in Go |
| Typed error channel | No: it does not fit the plain `error` type |
| Dependencies in the type | No: Go uses constructors for this |
| Lazy chained values | No: slower, and not like normal Go |

## Other work to know

- [IBM/fp-go `effect`](https://pkg.go.dev/github.com/IBM/fp-go/v2/effect): the Effect style in Go, with similar names.
- [`errgroup`](https://pkg.go.dev/golang.org/x/sync/errgroup): small and common. Its results have no type.
- [`sync.WaitGroup.Go`](https://pkg.go.dev/sync#WaitGroup.Go): in the standard library since Go 1.25. Its function must not panic.
- [Go 1.27](https://go.dev/doc/go1.27): generic methods, though not on interfaces, and a `goroutineleak` profile in `runtime/pprof` that tests can use.
