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
- **conc loses results after a failure.** A result pool without `WithCollectErrored` drops each result after the last task that failed. Three tasks of which the second fails give only the first result.
- **pond's `Stop` cancels nothing.** It runs the whole queue, then cancels the context of the pool.

We read the next fact in the source but did not test it. When the queue of pond is full, the caller waits on the context of the pool. So a caller cannot cancel its own wait.

## The reports of the users of conc

On 2026-12-13 we read all 58 issues of conc, its pull requests and its discussions. Then we tested tick for each bug that tick could have too. It had one, the nil function, and that is fixed. The tests are in [conc_issues_test.go](../internal/combine/conc_issues_test.go) and in the packages.

| Bug in conc | In tick |
|---|---|
| Results are lost after a task fails ([#156](https://github.com/sourcegraph/conc/issues/156)) | `CollectAll` and `MapAll` return each result |
| Without a limit, tasks of a stream can run one after the other ([#153](https://github.com/sourcegraph/conc/issues/153), [#112](https://github.com/sourcegraph/conc/issues/112)) | With `NoLimit`, each task starts at once |
| Many errors become a deep chain ([#143](https://github.com/sourcegraph/conc/issues/143), [#139](https://github.com/sourcegraph/conc/issues/139)) | The errors are one flat list |
| `Go` after `Wait` panics with "send on closed channel" ([#103](https://github.com/sourcegraph/conc/issues/103)) | A group panics with the name of the task. A pool returns `ErrClosed` |
| A task cannot start a task ([#133](https://github.com/sourcegraph/conc/issues/133)) | It can, until the last task has ended |
| A panic does not cancel the other tasks ([#106](https://github.com/sourcegraph/conc/issues/106)) | It cancels them |
| A nil callback panics far from the mistake ([#144](https://github.com/sourcegraph/conc/issues/144)) | Was true in `batch` and `guard`. Now they panic when you create the part |

The users also asked for features. tick adds no new function for them:

| Wish | In tick |
|---|---|
| A side task that stops with the main work ([#141](https://github.com/sourcegraph/conc/issues/141)) | [Cancel the context when the main task is done](guide.md#stop-a-side-task-with-the-main-task) |
| One limit for several pools ([#84](https://github.com/sourcegraph/conc/issues/84)) | [One `Pool` that the groups share](guide.md#share-one-limit-between-several-groups) |
| A map as input ([#136](https://github.com/sourcegraph/conc/issues/136)) | `Stream` with `maps.Keys` |
| Know which task gave a result ([#110](https://github.com/sourcegraph/conc/issues/110)) | The index in the results of `Map`, `MapAll`, `Collect` and `CollectAll` |
| A wait that ends early ([#17](https://github.com/sourcegraph/conc/issues/17)) | `Task.WaitContext` |
| A function for each error ([#89](https://github.com/sourcegraph/conc/issues/89)) | `Hook.TaskEnd` |
| A custom pool of goroutines ([#135](https://github.com/sourcegraph/conc/issues/135)) | No. `Run` must own its goroutines |

## The cost of the chained style of Effect

Five steps that depend on each other, with almost no work:

| Method | Time | Allocations |
|---|---|---|
| Plain calls | 10-11 ns | 0 |
| Lazy chained values (`FlatMap`) | 246-265 ns | 9 |

For the speed of conc and pond, see [benchmarks.md](benchmarks.md).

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
