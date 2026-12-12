# bench

This module compares the speed of tick with conc, pond, `errgroup` and plain goroutines. It is a separate module, so that tick itself has no dependencies.

Use it before and after a change that can affect speed:

```sh
go test -run xxx -bench . -count 6 | tee new.txt
benchstat old.txt new.txt
```

A change counts only if `benchstat` shows a difference. If it shows `~`, the difference is noise.

The results and the past attempts are in [docs/benchmarks.md](../docs/benchmarks.md). Add yours there, also if it failed.
