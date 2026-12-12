# Benchmarks

Measured on 2026-12-12 with Go 1.27.5 on an Apple M1 Pro with 10 CPUs. Medians of six runs, on a machine in normal use. Most numbers vary by 5 to 20%. Versions: conc at `5f936abd7ae8`, pond v2.7.3.

```sh
cd bench && go test -run xxx -bench . -count 6 | tee new.txt && benchstat new.txt
```

## Groups

| Method | 8 tiny tasks, start and wait | Allocations | One tiny task in an open group | Allocations |
|---|---|---|---|---|
| plain `go` with a `sync.WaitGroup` | 3.3 us | 9 | 457 ns | 1 |
| conc pool, no errors or context | | | 613 ns | 0 |
| `errgroup` | 4.7 us | 12 | 753 ns | 1 |
| conc pool with a context | 6.0 us | 29 | 773 ns | 2 |
| **tick `Run`** | 5.7 us | 17 | 821 ns | 1 |
| pond group | 7.6 us | 45 | | |

## Many items

1000 items with almost no work, limit 16:

| Method | Time | Allocations |
|---|---|---|
| **tick `Map`** | 22 us | 15 |
| conc `iter.Mapper` | 52 us | 23 |
| `errgroup` | 747 us | 2007 |
| conc `stream`, in order | 1053 us | 3042 |
| **tick `Stream`**, in order | 1107 us | 2477 |

With 100 items of 30,000 loop steps, `Map` takes 653 us and conc 698 us ± 27%, which is no clear difference.

## Long-lived

| Method | Time | Allocations |
|---|---|---|
| **tick `Pool.Go`**, context that cannot end | 485 ns | 1 to 2 |
| pond `Go`, no result | 489 ns | 0 |
| **tick `Pool.Go`**, context that can end | 874 ns | 2 |
| pond `Submit`, with a result | 1385 ns | 6 |
| **tick `Batcher`**, 500 callers, round trip of 100 us | 0.74 us for each call | 0 |
| The same calls one by one | 124 us for each call | 0 |

## Wrappers

Added to a call of 9 ns:

| Wrapper | Time | Allocations |
|---|---|---|
| `Retry`, when the first attempt succeeds | below 1 ns | 0 |
| `Breaker` | 30 ns | 0 |
| `RateLimiter`, when a turn is free | 37 ns | 0 |
| `Timeout` | 387 ns | 4 |
| `Hedge`, when the first copy is in time | 507 ns | 5 |
| `Share`, one caller | 978 ns | 6 |

## What this means

These are results of one machine. On a server with 4 CPUs (AMD EPYC, Linux), `Group.Go` was as fast as `errgroup`, `Pool.Go` took almost twice the time of pond, and the gain of `Batcher` was 110 times.

- Parking and waking goroutines takes most of the time in the CPU profiles of groups. The code of tick is a small part.
- One `Group.Go` costs more than each alternative in the table. It also returns a typed result, names the task and stops at a cancel.
- `Stream` starts a task and switches between goroutines for each item, and `Map` does not. Use `Map` when the items fit in a slice.
- `Batcher` is the part that makes a program faster: about 170 times here. The gain depends on the round trip and the number of callers.

## Tried

Record an attempt here, also one that failed, so that nobody repeats it.

| Change | Result |
|---|---|
| Group workers end once the body has returned, instead of waiting for the channel to close | 8 tasks 13% faster, `Map` 20% faster |
| `Map`: each worker starts the next one only while items remain | 1000 items 69% faster, 53 to 13 allocations |
| `Map`: each worker starts 2, 3 or 4 others | Half as fast on small items, no measurable gain on large ones |
| `Stream`: a buffered channel of jobs | No gain |
| `Stream`: a ring of results and workers of its own, instead of a `Group` | 1000 tiny items in 801 to 929 us instead of 1107 to 1192, and 36 allocations instead of 2477. The owner chose the `Group`: it is half the code, and one scheduler instead of two |
