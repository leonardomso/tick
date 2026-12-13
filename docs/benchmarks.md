# Benchmarks

This file has the cost of each part of tick, and the list of [past attempts](#past-attempts) to make it faster. [bench](../bench/README.md) explains how to measure.

- **Date**: 2026-12-13, with Go 1.27.5.
- **Machine**: a virtual Linux server with 4 CPUs (AMD EPYC). Other programs share its hardware.
- **Numbers**: the median of ten runs of 150 ms, with 4 CPUs if the text does not say more. Many numbers change by 10 to 30% between runs.
- **Versions**: conc at `5f936abd7ae8`, pond v2.7.3.

## Summary

- A task costs less than 1 microsecond. A call over a network costs much more, so choose a part for its behavior and not for its speed.
- `Batcher` is the part that makes a program faster: about 95 times in this test. The gain depends on the round trip and the number of callers.
- Against conc, tick is faster for single tasks, items, streams and collected results. For 8 small tasks there is no clear difference. tick uses fewer allocations in each case except one: a single task in a conc pool without a context.
- Use `Map` if the items fit in a slice. `Stream` costs more than 10 times as much for each item, because it gives the results one by one.
- If all CPUs are busy, tick is as fast as other code. It [never waits behind the other goroutines](#busy-cpus) on purpose.

tick is slower in these cases:

- **8 tiny tasks**: `Run` takes 2 times as long as plain goroutines. It also has a limit, a context, names and errors.
- **Many tasks of about 30 us in a group, with 4 CPUs**: 64 tasks take 28% longer than with conc, and 16 tasks 11%. With 1 CPU, or with tasks that sleep, there is no difference. `Map` does not have this cost.
- **`Race` of 2 tiny tasks**: 2 times as long as plain goroutines. With 8 tasks there is no difference.
- **`Pool.Go`**: 1.5 times as long as `Go` of pond, which gives no result. With a result, pond takes more than 3 times as long as tick.

## With 1 CPU

The order of the methods can change with 1 CPU, because no work runs at the same time:

| Work | tick | conc | Plain goroutines |
|---|---|---|---|
| One small task | 130 ns | 255 ns | 672 ns |
| 8 small tasks | 2.7 us | 2.9 us | 1.5 us |
| `Map`, 1000 small items | 9.9 us | 11.5 us | 7.8 us |
| `ForEach`, 1000 small items | 7.3 us | 8.1 us | |
| `MapAll`, 1000 small items | 15 us | 882 us | |
| `Collect`, 1000 small tasks | 136 us | 895 us | |
| `Stream`, 1000 small items | 94 us | 436 us | 310 us |
| `StreamUnordered`, 1000 small items | 93 us | | 332 us |
| `StreamTasks`, 1000 small tasks | 177 us | 449 us | |
| `Pool.Go` | 97 ns | | |

`Go` of pond takes 64 ns, and 314 ns with a result. The other tables in this file are for 4 CPUs.

## Groups

| Method | One small task in an open group | Allocations | Start 8 small tasks and wait | Allocations |
|---|---|---|---|---|
| **tick `Run`** | 135 ns | 1 | 3.5 us | 14 |
| plain `go` with a `sync.WaitGroup` | 246 ns | 1 | 1.7 us | 9 |
| conc pool, no errors or context | 261 ns | 0 | | |
| conc `WaitGroup`, no limit, errors or context | | | 1.7 us | 9 |
| conc pool with a context | 299 ns | 2 | 3.4 us | 29 |
| `errgroup` | 335 ns | 1 | 2.7 us | 12 |
| pond group | | | 4.8 us | 45 |

A `Race` of 2 tasks takes 1.9 us, and plain goroutines take 0.9 us. A `Race` of 8 tasks takes 3.2 us, and plain goroutines take 3.5 us.

A `Try` of a tiny function takes 11 ns without an allocation. `panics.Try` of conc takes 13 ns and 1 allocation.

## Many items

1000 items with almost no work, and a limit of 16:

| Method | Time | Allocations |
|---|---|---|
| **tick `ForEach`** | 8.4 us | 11 |
| **tick `ForEachIndex`** | 8.7 us | 12 |
| plain goroutines that share an index | 9.3 us | 34 |
| **tick `Map`** | 10 us | 12 |
| **tick `MapAll`** | 17 us | 14 |
| conc `iter.Iterator` | 18 us | 20 |
| conc `iter.Mapper` | 24 us | 23 |
| **tick `Stream`**, in order | 159 us | 32 |
| **tick `Collect`** | 195 us | 2009 |
| **tick `StreamTasks`**, in order | 208 us | 1037 |
| **tick `StreamUnordered`** | 209 us | 32 |
| `errgroup` | 378 us | 2007 |
| plain goroutines, in order | 399 us | 53 |
| plain goroutines, in any order | 446 us | 36 |
| conc `stream`, in order | 502 to 512 us | 3041 |
| conc result pool with a context | 1057 to 1062 us | 4398 |

With 100 items of 30,000 loop steps each, `Map` takes 571 us and conc takes 546 us. This is not a clear difference.

If a few items are slow, `StreamUnordered` is much faster than an ordered stream. This is the time for 200 items, where one item in ten waits 1 ms:

| Method | Time |
|---|---|
| **tick `StreamUnordered`** | 2.2 ms |
| plain goroutines, in any order | 2.3 ms |
| **tick `Stream`** | 10.7 ms |
| conc `stream` | 10.8 ms |

## Pool and batcher

| Method | Time | Allocations |
|---|---|---|
| pond `Go`, no result | 219 ns | 0 |
| **tick `Pool.Go`**, context that cannot end | 329 ns | 1 |
| **tick `Pool.Go`**, context that can end | 420 ns | 2 |
| **tick `Pool.GoKey`**, 100 keys | 558 ns | 1 |
| pond `Submit`, with a result | 1124 ns | 6 |
| **tick `Batcher`**, 200 callers, round trip of about 1 ms | 11 us for each call | 0 |
| The same calls one by one | 1048 us for each call | 3 |

The test asks for a round trip of 100 us, but a sleep takes about 1 ms on this machine.

## Wrappers

The time of a call through a wrapper. The call itself takes 6 ns:

| Wrapper | Time | Allocations | The same work without tick |
|---|---|---|---|
| `Retry`, when the first attempt succeeds | 7 ns | 0 | |
| `Breaker` | 11 ns | 0 | 36 ns for one shared mutex |
| `Breaker`, with 4 CPUs at once | 20 ns | 0 | the same |
| `RateLimiter`, when a turn is free | 42 ns | 0 | |
| `Timeout` | 366 ns | 4 | 383 ns |
| `Hedge`, when the first copy is fast enough | 399 ns | 5 | 275 ns |
| `Share`, one caller | 677 ns | 5 | 510 ns |

## Busy CPUs

A library can be fast on an idle machine, and slow on a busy one. In this test, 16 other goroutines use the 4 CPUs all the time, for 50 us at a time:

| Work | tick | Old tick | conc | `errgroup` |
|---|---|---|---|---|
| Start 8 small tasks and wait | 6.4 us | 368 us | 5.6 us | 5.2 us |
| `Map`, 100 small items | 3.3 us | 183 us | | |
| One task, 16 callers of one group | 741 ns | 78 us | | |
| One task, 16 callers of one pool | 597 ns | 671 ns | | |

"Old tick" is commit `0f764a8`. It called `runtime.Gosched` before it waited, because tiny tasks then end without a wake. But with busy CPUs, `Gosched` puts the goroutine behind all the others. If they compute for 20 ms at a time, those 8 tasks took 92 ms.

So tick never calls `runtime.Gosched`. It also measures how long its workers need to come, and calls more of them if they come late.

## Before and after

The gain of the work on speed in December 2026. Both versions ran in turns on the same machine. "Before" is commit `971d655`.

| Work | Before | After | Change | Change with 1 CPU | Allocations |
|---|---|---|---|---|---|
| One small task | 339 ns | 135 ns | -60% | -55% | 1 to 1 |
| One small task, many callers | 667 ns | 334 ns | -50% | -54% | 1 to 1 |
| 8 small tasks | 3.4 us | 3.5 us | no clear change | -7% | 17 to 14 |
| `Map`, 1000 small items | 15.8 us | 10.2 us | -36% | -31% | 14 to 12 |
| `Map`, 100 slow items | 646 us | 571 us | -12% | no clear change | 23 to 23 |
| `Stream`, 1000 small items | 732 us | 159 us | -78% | -83% | 2602 to 32 |
| `Pool.Go`, context that cannot end | 335 ns | 329 ns | no clear change | -29% | 1 to 1 |
| `Pool.Go`, context that can end | 1084 ns | 420 ns | -61% | -53% | 2 to 2 |
| `Breaker` | 32 ns | 11 ns | -66% | -66% | 0 |
| `Breaker`, with 4 CPUs at once | 116 ns | 20 ns | -83% | | 0 |
| `RateLimiter`, when a turn is free | 46 ns | 42 ns | -9% | -8% | 0 |
| `RateLimiter`, with 4 CPUs at once | 90 ns | 111 ns | +23% | | 0 |
| `Hedge` | 442 ns | 399 ns | -10% | -15% | 5 to 5 |
| `Share`, many callers of one key | 798 ns | 731 ns | -8% | -7% | 5 to 4 |

`Retry`, `Timeout` and `Batcher` have no clear change in time.

## Past attempts

Add each attempt here, also if it failed. Then nobody does it again. A row about a yield is about `runtime.Gosched`. All yields that were kept at first are gone now: see [Busy CPUs](#busy-cpus).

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
| `ForEach`: a loop of its own for each kind of function, after the first item | `ForEach` 17% faster with 1 CPU and 8% with 4, `Map` 5% with 1 |
| `ForEach`: one loop with a `switch` for the kind | `ForEach` 9% and `Map` 6% slower with 4 CPUs. Not kept |
| `Map`: new fields at the front of the struct | `ForEach` 4% slower, `Map` 3%. They are now at the end |
| `StreamUnordered`: new fields in the queue of `Stream` | `Stream` 4 to 9% slower. One flag, without a larger struct, costs nothing |
| `Group`: a worker yields to a caller of `Go` while few tasks are ready | 64 tasks of 30 us 10% faster. Kept at first, and removed with the other yields |
| `Group`: ignore that the last task was tiny | One task 8 to 173% slower, 8 tasks 16 to 47%. Not kept |
| `Group`: delay each wake | No clear gain. Not kept |
| `Pool`: a list through the tasks, instead of a channel | Callers at once 40% slower, 16 bytes more for each task. Not kept |
| `Pool`: a ring of tasks under one lock | `Go` about 50% faster on an idle machine, together with yields at the lock |
| `Pool`: yield up to 12 times before the sleep on the lock | `Go` 37% faster on an idle machine. Kept at first, and removed with the other yields |
| `Pool`: find the key with a method call under the lock | `Go` 10 to 18% slower. Not kept |
| `Pool`: the key beside the task in the ring | Callers at once 6 to 14% slower. Not kept |
| `Pool`: wake the worker that slept last | `Go` 38% slower. Not kept |
| `Run` and `Map`: look for stuck tasks only after a cancel | No cost, except 1 allocation if the caller really sleeps |
| No yields at all | With busy CPUs 50 to 100 times faster. On an idle machine 8 tiny tasks take 20% longer, a `Race` of 2 tiny tasks 130%, 64 tasks of 30 us 19% |
| A yield that is skipped for some time after a slow one | As fast as no yields with busy CPUs. On an idle machine it helped only `Race`. Not kept |
| After a tiny task, call one more worker for each 8 ready tasks | With busy CPUs, one task in 100 took 20 ms. Not kept |
| After a tiny task, always call more workers | With busy CPUs as good as now, but `Pool.Go` 40% slower and one task 20% on an idle machine. Not kept |
| After a tiny task, call one worker, but more if the last one came late | Kept. It needs the clock only after a tiny task |
