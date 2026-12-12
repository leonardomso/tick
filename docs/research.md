# Research: conc, pond and Effect

Checked on 2026-12-12 by reading the source and running tests with Go 1.27.5 on a 4 vCPU Linux machine. Versions: conc at `5f936abd7ae8`, pond v2.7.3. The tests and benchmarks are in [research/conc_pond_test.go.txt](research/conc_pond_test.go.txt); rename the file to `.go` in a module that requires both packages to run it.

## conc and pond compared

| | [conc](https://github.com/sourcegraph/conc) | [pond](https://github.com/alitto/pond) |
|---|---|---|
| Built for | Start, wait, done | Long-lived pool with a queue |
| Queue | None: `Go` blocks when the pool is full | Yes, unlimited by default |
| When full | Always waits | Waits, or rejects if asked to |
| Panic | Held until `Wait`, then raised again; only the first is kept | Becomes an error on the returned `Task` |
| Errors | All joined, or only the first | Only the first, per group |
| Cancel on first error | Optional | Automatic in groups |
| Results in order | Yes, plus ordered streams and parallel map | Yes, in groups |
| Live counts, resize, sub-pools | No | Yes |
| Maintenance | Last code change January 2024, latest tag v0.3.0 | Active, last change October 2026 |

Use conc for work that starts some goroutines and waits for them. Use pond for a pool that lives as long as the process.

## Behaviors confirmed by a test

- **pond can hide a panic.** If the `Task` from `Submit` is ignored, nothing is logged. Only `FailedTasks` goes up.
- **conc reports a panic late.** Nothing is known until `Wait`.
- **conc ignores a cancel when full.** On a `ContextPool` at its limit, `Go` stays blocked after the context is canceled, and the task still runs.
- **pond's `Stop` cancels nothing.** It runs the whole queue, then cancels the context of the pool.

Found by reading, not tested: pond's blocking submit on a full queue waits on the context of the pool, so a caller cannot cancel its own wait.

## Benchmarks

Cost of one tiny task. Three runs each, and the numbers are noisy.

| Method | Time | Allocations |
|---|---|---|
| pond `Go`, 16 workers, queue of 1024 | 89-113 ns | 0 |
| conc pool, limit 16 | 344-430 ns | 0 |
| `errgroup`, limit 16 | 567-631 ns | 1 |
| plain `go` with a `sync.WaitGroup` | 650-768 ns | 1 |
| conc `WaitGroup` | 600-1014 ns | 1 |
| pond `Submit`, 16 workers, queue of 1024 | 861-945 ns | 6 |

Starting 8 tasks and waiting for them:

| Method | Time | Allocations |
|---|---|---|
| conc `WaitGroup` | 2.3-2.6 us | 9 |
| conc pool, limit 4 | 4.0-4.3 us | 11 |
| pond group | 6.8-7.1 us | 45 |

Five dependent steps, to price the chained style of Effect:

| Method | Time | Allocations |
|---|---|---|
| Plain calls | 10-11 ns | 0 |
| Lazy chained values (`FlatMap`) | 246-265 ns | 9 |

A network or database call usually costs far more than any of these. The main gain of tick is fewer bugs; batching is where it can also make programs faster.

## Ideas from Effect

| Idea in [Effect](https://effect.website/docs/) | In tick |
|---|---|
| Child tasks cannot outlive their parent | Take it: `Run` waits for every task |
| Expected errors, defects and interruption are kept apart ([Cause](https://effect.website/docs/data-types/cause/)) | Take it, through `errors.Is` and `errors.As` |
| A concurrency option on each fan-out | Take it, and make it required |
| Finalizers that always run ([Scope](https://effect.website/docs/resource-management/scope/)) | Take it, in reverse order |
| Composable retry [schedules](https://effect.website/docs/scheduling/introduction/) | Take the idea, keep it small |
| Automatic batching of calls | Take it, as `Batcher` |
| Interrupting a fiber from outside | Not possible in Go |
| Typed error channel | Skip: it works against the plain `error` type |
| Dependencies in the type | Skip: constructors do this in Go |
| Lazy chained values | Skip: slower, and unlike normal Go |

## Other work to know

- [IBM/fp-go `effect`](https://pkg.go.dev/github.com/IBM/fp-go/v2/effect): the Effect style in Go, with names modeled on it.
- [`errgroup`](https://pkg.go.dev/golang.org/x/sync/errgroup): the common small choice, with untyped results.
- [`sync.WaitGroup.Go`](https://pkg.go.dev/sync#WaitGroup.Go): standard since Go 1.25. Its function must not panic.
- [Go 1.27](https://go.dev/doc/go1.27): generic methods, though not on interfaces, and a `goroutineleak` profile in `runtime/pprof` that tests can use.
