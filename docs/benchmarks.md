# Benchmarks

This file has the cost of each part of tick, and the list of [past attempts](#past-attempts) to make it faster. [bench](../bench/README.md) explains how to measure.

- **Date**: 2026-12-12, with Go 1.27.5.
- **Machine**: a virtual Linux server with 4 CPUs (AMD EPYC). Other programs share its hardware.
- **Numbers**: the median of ten runs of 200 ms, with 4 CPUs if the text does not say more. Most numbers change by 10 to 30% between runs.
- **Versions**: conc at `5f936abd7ae8`, pond v2.7.3.

## Summary

- A task costs less than 1 microsecond. A call over a network costs much more, so choose a part for its behavior and not for its speed.
- `Batcher` is the part that makes a program faster: about 140 times in this test. The gain depends on the round trip and the number of callers.
- Against conc, tick is faster for single tasks, 8 tasks, streams and collected results. It also uses fewer allocations there.
- `Map` is as fast as plain goroutines, and at least as fast as conc.
- Use `Map` if the items fit in a slice. `Stream` costs about 10 times more for each item, because it gives the results one by one.

tick is slower in these cases:

- **8 tiny tasks**: `Run` takes 1.8 times as long as plain goroutines. It also has a limit, a context, names and errors.
- **`Pool.Go`**: 1.8 times as long as `Go` of pond with 4 CPUs, and 2.8 times with 1. `Go` of pond gives no result. With a result, pond takes 4 times as long as tick.
- **`ForEach`**: 1.4 times as long as conc with 1 CPU, and the same with 4. conc has no errors and no context there.
- **64 tasks of about 30 us, with 4 CPUs**: 12% longer than conc. With 16 tasks, or with 1 CPU, there is no difference.

## With 1 CPU

The order of the methods can change with 1 CPU, because no work runs at the same time:

| Work | tick | conc | Plain goroutines |
|---|---|---|---|
| One small task | 190 ns | 385 ns | 962 ns |
| 8 small tasks | 3.5 us | 4.3 us | 2.0 us |
| `Map`, 1000 small items | 13.6 us | 13.9 us | 13.7 us |
| `ForEach`, 1000 small items | 11.0 us | 7.8 us | |
| `MapAll`, 1000 small items | 24 us | 1573 us | |
| `Collect`, 1000 small tasks | 226 us | 1703 us | |
| `Stream`, 1000 small items | 106 us | 624 us | 371 us |
| `StreamTasks`, 1000 small tasks | 209 us | 598 us | |

The other tables in this file are for 4 CPUs.

## Groups

| Method | One small task in an open group | Allocations | Start 8 small tasks and wait | Allocations |
|---|---|---|---|---|
| **tick `Run`** | 238 ns | 1 | 5.3 us | 12 |
| plain `go` with a `sync.WaitGroup` | 421 ns | 1 | 2.8 us | 9 |
| conc pool, no errors or context | 456 ns | 0 | | |
| conc `WaitGroup`, no limit, errors or context | | | 3.0 us | 9 |
| conc pool with a context | 567 ns | 2 | 6.8 us | 29 |
| `errgroup` | 572 ns | 1 | 5.4 us | 12 |
| pond group | | | 8.6 us | 45 |

A `Race` of 2 tasks takes 1.9 us, and plain goroutines take 1.7 us. A `Race` of 8 tasks takes 4.3 us, and plain goroutines take 5.6 us.

A `Try` of a tiny function takes 17 ns without an allocation. `panics.Try` of conc takes 21 ns and 1 allocation.

## Many items

1000 items with almost no work, and a limit of 16:

| Method | Time | Allocations |
|---|---|---|
| **tick `ForEach`** | 13 us | 11 |
| conc `iter.Iterator` | 12 us | 20 |
| **tick `Map`** | 17 us | 11 |
| plain goroutines that share an index | 18 us | 34 |
| conc `iter.Mapper` | 21 us | 23 |
| **tick `MapAll`** | 31 us | 13 |
| **tick `Stream`**, in order | 196 us | 32 |
| **tick `Collect`** | 270 us | 2008 |
| **tick `StreamTasks`**, in order | 345 us | 1037 |
| plain goroutines, in order | 559 us | 53 |
| `errgroup` | 677 us | 2007 |
| conc `stream`, in order | 840 to 855 us | 3041 |
| conc result pool with a context | 1832 to 1972 us | 4341 |

With 100 items of 30,000 loop steps each, `Map` takes 731 us and conc takes 749 us. This is not a clear difference.

## Pool and batcher

| Method | Time | Allocations |
|---|---|---|
| pond `Go`, no result | 181 ns | 0 |
| **tick `Pool.Go`**, context that cannot end | 320 ns | 1 |
| **tick `Pool.Go`**, context that can end | 390 ns | 1 |
| pond `Submit`, with a result | 1277 ns | 6 |
| **tick `Batcher`**, 200 callers, round trip of about 1 ms | 7.8 us for each call | 0 |
| The same calls one by one | 1066 us for each call | 2 |

The test asks for a round trip of 100 us, but a sleep takes about 1 ms on this machine.

## Wrappers

The time of a call through a wrapper. The call itself takes 3 ns:

| Wrapper | Time | Allocations | The same work without tick |
|---|---|---|---|
| `Retry`, when the first attempt succeeds | 6 ns | 0 | |
| `Breaker` | 15 ns | 0 | 29 ns for one shared mutex |
| `Breaker`, with 4 CPUs at once | 26 ns | 0 | the same |
| `RateLimiter`, when a turn is free | 42 ns | 0 | |
| `Timeout` | 530 ns | 4 | 539 ns |
| `Hedge`, when the first copy is fast enough | 621 ns | 5 | 420 ns |
| `Share`, one caller | 1368 ns | 5 | 989 ns |

## Before and after

The gain of the work on speed in December 2026. Both versions ran in turns on the same machine. "Before" is commit `971d655`.

| Work | Before | After | Change | Change with 1 CPU | Allocations |
|---|---|---|---|---|---|
| One small task | 565 ns | 238 ns | -58% | -60% | 1 to 1 |
| 8 small tasks | 6.5 us | 5.3 us | -20% | -35% | 17 to 12 |
| `Map`, 1000 small items | 29.7 us | 17.3 us | -42% | -45% | 14 to 11 |
| `Stream`, 1000 small items | 1188 us | 196 us | -84% | -88% | 2577 to 32 |
| `Race` of 2 tasks | 2.7 us | 1.9 us | -28% | -32% | 9 to 5 |
| `Race` of 8 tasks | 6.4 us | 4.3 us | -33% | -45% | 21 to 11 |
| `Pool.Go`, context that cannot end | 417 ns | 320 ns | -23% | -17% | 1 to 1 |
| `Pool.Go`, context that can end | 885 ns | 390 ns | -56% | -48% | 2 to 1 |
| `Breaker` | 21 ns | 15 ns | -27% | -21% | 0 |
| `Breaker`, with 4 CPUs at once | 71 ns | 26 ns | -63% | | 0 |
| `RateLimiter`, when a turn is free | 56 ns | 42 ns | -25% | no clear change | 0 |

`Map` with slow items, `Retry`, `Timeout`, `Share` and `Batcher` have no clear change in time. `Hedge` is 7% faster with 1 CPU, and has no clear change with 4.

## Past attempts

Add each attempt here, also if it failed. Then nobody does it again.

| Change | Result |
|---|---|
| Group workers end once the body has returned, instead of waiting for the channel to close | 8 tasks 13% faster, `Map` 20% faster |
| `Map`: each worker starts the next one only while items remain | 1000 items 69% faster, 53 to 13 allocations |
| `Map`: a helper function for each item | 1 to 2 ns more for each item, so tiny items take 7 to 14% longer. This is also true if Go inlines the function |
| `Map`: each worker starts 2, 3 or 4 others | Half as fast on small items, no measurable gain on large ones |
| `Stream`: a buffered channel of jobs | No gain |
| `Stream`: a ring of results and workers of its own, instead of a `Group` (an early try) | 1000 small items take 801 to 929 us, before 1107 to 1192. Allocations go from 2477 to 36. It was not kept then, because it needed a second scheduler. See the last row |
| `Contest` counts and waits for its copies | `Race` 24 to 30% faster, about half the allocations |
| `Breaker`: an atomic instead of the lock while it counts no failure | 31% faster alone, 57% with many callers |
| `Share`: the node of a call is its first context | 6 to 5 allocations, no clear gain in time |
| `Contest`: fewer fields | 48 bytes less, no clear gain in time |
| `RateLimiter`: no division if the period is not full | 14% faster with many callers |
| `RateLimiter`: one division for a free turn | 6% faster alone, no gain with many callers |
| `RateLimiter`: read the clock before the lock | 8% faster with many callers. Not kept: a start could have an older time than the model allows |
| `Share`: no `select` if the context cannot end | No gain. Not kept |
| `Finish` of a task: one atomic swap instead of a lock | Kept, as a part of the gains of `Pool` below |
| `Pool`: a context for the task only if the task needs one | A call with a context that can end is 62% faster, 448 to 170 ns. A task that calls `ctx.Done` makes 5 allocations, before 3 |
| `Pool`: no new context for `context.Background()` | 2 to 1 allocations, 22% faster |
| `Batcher`: no second counter of goroutines in `Drain` | 3% faster |
| `Pool`: a gate that only counts | No gain. Not kept |
| `Pool`: no gate at all, to find the upper limit | At most 4%, and only with 1 CPU |
| `Exec`: a separate path without a hook | No gain for `Map` or `Pool`. Not kept |
| `Batcher`: room for one item inside the batch | 3 to 2 allocations, no clear gain in time. Not kept: it keeps the item in memory longer |
| `Batcher`: `runtime.Gosched` before each batch | 15 to 60% faster. Not kept: with all CPUs busy, one batch took 75 ms instead of 0.5 us |
| `Batcher`: no deferred unlocks | No gain. Not kept |
| `Group`: workers take ready tasks from a list under one lock, without a channel | One task 59% faster, `Stream` 42% |
| `Group`: a `Go` at a full group yields once before it waits | One task 20% faster, 8 tasks 10%, 15 to 12 allocations |
| `Group`: a worker yields before it waits | One task 17% slower, 8 tasks 12% slower. Not kept |
| `Group`: only one worker on its way to the list | 8 tiny tasks are fastest, tasks of 30 us are 24 to 70% slower. Not kept |
| `Group`: 2 or 3 workers on their way, with 4 CPUs | Tasks of 30 us are 10 to 24% slower. Not kept |
| `Group`: the body starts the missing workers when it stops giving tasks | Tasks of 30 us are up to 42% slower. Not kept |
| `Group`: a worker that comes too late ends, and does not wait | No clear gain. Kept, because it is simpler |
| `Group`: the body yields before it waits for the end | `Run` with one task 14% faster with 1 CPU |
| `Group`: a worker lets the body give more work before the last ready task | 64 tasks of 30 us: from 23% slower to no clear difference |
| `Map`: one deferred function for all the calls of a worker | 1000 tiny items 37% faster with 4 CPUs, 40 to 47% with 1 |
| `Map`: one worker for each CPU, after a first item of 2 us or more | 100 items of 30,000 loop steps 16% faster, tiny items unchanged |
| `Map`: the same, but at once | 100 items of 30,000 loop steps 16 to 21% faster, tiny items 27 to 63% slower. Not kept |
| `Map`: `ctx.Done()` for each item, instead of `ctx.Err()` | Slower. Not kept |
| `Map`: local copies of the fields | 12% slower. Not kept |
| `Stream`: a ring of results, and workers that are tasks of a `Group` | 1000 small items 81% faster with 4 CPUs, 2393 to 32 allocations |
