# Benchmarks

This file has the cost of each part of tick, and the list of past attempts to make it faster. [bench](../bench/README.md) explains how to measure.

- **Date**: 2026-12-12, with Go 1.27.5.
- **Machine**: Apple M1 Pro with 10 CPUs, in normal use.
- **Numbers**: the median of six runs. Most numbers change by 5 to 20% between runs.
- **Versions**: conc at `5f936abd7ae8`, pond v2.7.3.

## Summary

- A task costs less than 1 microsecond. A call over a network costs much more, so choose a part for its behavior and not for its speed.
- `Batcher` is the part that makes a program faster: about 170 times in this test. The gain depends on the round trip and the number of callers.
- Use `Map` if the items fit in a slice. `Stream` costs about 50 times more, because it starts a task for each item.
- One `Group.Go` costs more than the other methods in its table. It also returns a typed result, names the task and stops at a cancel.
- In a group, most of the time goes to goroutines that stop and start. The code of tick is a small part.

Another machine gives other numbers. On a Linux server with 4 CPUs (AMD EPYC), `Group.Go` was as fast as `errgroup`. `Pool.Go` took almost twice the time of pond. `Batcher` was 110 times faster than single calls.

## Groups

| Method | Start 8 small tasks and wait | Allocations | One small task in an open group | Allocations |
|---|---|---|---|---|
| plain `go` with a `sync.WaitGroup` | 3.3 us | 9 | 457 ns | 1 |
| conc pool, no errors or context | | | 613 ns | 0 |
| `errgroup` | 4.7 us | 12 | 753 ns | 1 |
| conc pool with a context | 6.0 us | 29 | 773 ns | 2 |
| **tick `Run`** | 5.7 us | 17 | 821 ns | 1 |
| pond group | 7.6 us | 45 | | |

## Many items

1000 items with almost no work, and a limit of 16:

| Method | Time | Allocations |
|---|---|---|
| **tick `Map`** | 22 us | 15 |
| conc `iter.Mapper` | 52 us | 23 |
| `errgroup` | 747 us | 2007 |
| conc `stream`, in order | 1053 us | 3042 |
| **tick `Stream`**, in order | 1107 us | 2477 |

With 100 items of 30,000 loop steps each, `Map` takes 653 us and conc takes 698 us ± 27%. This is not a clear difference.

## Pool and batcher

| Method | Time | Allocations |
|---|---|---|
| **tick `Pool.Go`**, context that cannot end | 485 ns | 1 to 2 |
| pond `Go`, no result | 489 ns | 0 |
| **tick `Pool.Go`**, context that can end | 874 ns | 2 |
| pond `Submit`, with a result | 1385 ns | 6 |
| **tick `Batcher`**, 500 callers, round trip of 100 us | 0.74 us for each call | 0 |
| The same calls one by one | 124 us for each call | 0 |

## Wrappers

The time that a wrapper adds to a call of 9 ns:

| Wrapper | Time | Allocations |
|---|---|---|
| `Retry`, when the first attempt succeeds | below 1 ns | 0 |
| `Breaker` | 30 ns | 0 |
| `RateLimiter`, when a turn is free | 37 ns | 0 |
| `Timeout` | 387 ns | 4 |
| `Hedge`, when the first copy is fast enough | 507 ns | 5 |
| `Share`, one caller | 978 ns | 6 |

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
