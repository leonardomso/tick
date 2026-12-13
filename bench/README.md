# bench

This module compares the speed of tick with conc, pond, `errgroup` and plain goroutines. It is a separate module, so that tick itself has no dependencies.

Use it before and after a change that can affect speed.

## Measure a change

Use a Linux machine that runs nothing else. Run both versions on the same machine.

1. In this directory, measure the old code:

   ```sh
   go test -run xxx -bench . -benchmem -cpu 1 -count 10 | tee old.txt
   go test -run xxx -bench . -benchmem -cpu 4 -count 10 | tee -a old.txt
   ```

   Do not use `-cpu 1,4`. Go 1.27 then does the first run of each benchmark with the wrong number of CPUs, because these benchmarks use `b.Loop`.

2. Measure the new code in the same way, into `new.txt`.
3. Compare them with [benchstat](https://pkg.go.dev/golang.org/x/perf/cmd/benchstat):

   ```sh
   benchstat old.txt new.txt
   ```

4. Add the result to [docs/benchmarks.md](../docs/benchmarks.md), with the allocations and the number of CPUs. Add it also if the change failed, so that nobody tries it again.

A change counts only if `benchstat` shows a difference, with at least six runs of each side. If it shows `~`, the difference is noise.

## The files

| File | What it measures |
|---|---|
| `bench_test.go` | Groups, `Map`, `Stream`, the wrappers, the pool and the batcher |
| `items_test.go` | `ForEach`, `MapAll` and `StreamTasks` |
| `unordered_test.go` | `StreamUnordered` and `Stream`, with tiny items and with one slow item in ten |
| `collect_test.go` | `Collect` and `Try` |
| `race_test.go` | `Race` |
| `pool_test.go` | The pool, also with keys, with many callers and with slow tasks |
| `busy_test.go` | Groups, `Map` and the pool while other goroutines use all CPUs. Run it for each change of a scheduler |
| `fan_test.go` | Groups with tasks that compute or sleep |
| `conc_test.go` | Nothing. It has the tested code of [docs/from-conc.md](../docs/from-conc.md) |
| `floor_test.go` | The same work without tick, which is the lowest possible cost, and calls from many goroutines at once |
