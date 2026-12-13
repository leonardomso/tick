# Benchmarks

This file has the cost of each part of tick. [bench](../bench/README.md) explains how to measure.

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
- **`Pool.Go`**: 1.6 times as long as `Go` of pond, which gives no result. With a result, pond takes more than 3 times as long as tick.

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
| `Pool.Go` | 123 ns | | |

`Go` of pond takes 61 ns, and 353 ns with a result. The other tables in this file are for 4 CPUs.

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

A hook with `TaskStart` or `TaskEnd` adds about 25 ns to each item. A hook that has only `Panicked`, `Stuck` or `Lost` adds nothing.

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
| pond `Go`, no result | 141 ns | 0 |
| **tick `Pool.Go`**, context that cannot end | 232 ns | 1 |
| **tick `Pool.Go`**, context that can end, with a full queue | 672 ns | 5 |
| **tick `Pool.GoKey`**, 100 keys | 448 ns | 1 |
| pond `Submit`, with a result | 733 ns | 6 |
| **tick `Batcher`**, 200 callers, round trip of about 1 ms | 11 us for each call | 0 |
| The same calls one by one | 1048 us for each call | 3 |

A task that waits in the queue watches its context, so that it can leave the queue at once. This costs about 380 ns and 3 allocations, and only if its context can end. A task that a free worker takes at once does not pay for it.

A pool task that fails takes about 1 us longer than one that succeeds, and 4 allocations more. This is the price to [find each lost error](guide.md#find-each-lost-error).

A worker without work keeps its goroutine for a second. Without that, a task that needs a stack of 16 KB takes 9 times as long, because each new goroutine must grow its stack again.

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

| Work | tick | conc | `errgroup` |
|---|---|---|---|
| Start 8 small tasks and wait | 6.4 us | 5.6 us | 5.2 us |
| `Map`, 100 small items | 3.3 us | | |
| One task, 16 callers of one group | 741 ns | | |
| One task, 16 callers of one pool | 597 ns | | |

tick never calls `runtime.Gosched`. With it, tiny tasks can end without a wake, so they are faster on an idle machine. But with busy CPUs, `Gosched` puts the goroutine behind all the others. In our test, the 8 small tasks then took 368 us.

tick also measures how long its workers need to come, and calls more of them if they come late.
