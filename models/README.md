# models

These files are models of the schedulers of tick, in the language TLA+. [everystate](https://github.com/mattzcarey/everystate) checks every order of steps in a model. A test checks only the orders that happen while it runs.

Change a model when you change the scheduler that it describes.

## Run them

```sh
npm install --global everystate@0.4.10
models/check.sh               # the small sizes, as in CI
models/check.sh -large        # also the large sizes
models/check.sh gate          # one folder
go test -tags ticktrace -run Conforms ./...
```

Set `TICK_CONFORM_RUNS=500` to compare more recorded runs of `guard`, `Pool`, `Group`, `Map` and the streams. A test skips a run if everystate gives up on it, because too many states match.

You need everystate only for this. Users of tick do not need it.

## The files

| File | Meaning |
|---|---|
| `X.tla` | The model. A comment on each action names the Go function that it stands for |
| `XTrace.tla` | `X.tla` for recorded runs. It counts the steps in the log, so that a run cannot hide one |
| `X.cfg` | A small size. It must pass |
| `Runs.conf` | A size for recorded runs and `-simulate`. It is too large to check fully, so `check.sh` skips it |
| `X.simulate` | A size that is too large for a full check. Use it with `-simulate` |
| `TraceX.tla`, `TraceX.conform` | The model along one recorded run. The test writes the module `Log` with the steps of the run |
| `LargeX.cfg` | A large size. It must pass, and runs only with `-large` |
| `BrokenX.cfg` | The model with one mistake on purpose. everystate must find it, which proves that the check works |

## The models

| Folder | Code |
|---|---|
| [gate](gate/Gate.tla) | `Gate` in [internal/core](../internal/core/worker.go) |
| [group](group/Group.tla) | `Group` in [internal/group](../internal/group/scheduler.go), and `Close` and `Drain` of a [`Scope`](../internal/group/scope.go) |
| [outcome](outcome/Outcome.tla) | What `Run`, `RunAll`, `RunJoin`, a `Scope` and a `Loop` return, in [internal/group](../internal/group/outcome.go) and [internal/core](../internal/core/meaning.go) |
| [lost](lost/Lost.tla) | `Wait` and the report of a lost error in [internal/core](../internal/core/lost.go), with the garbage collector |
| [map](map/Map.tla) | `Map`, `MapAll`, `ForEach` and `ForEachIndex` in [internal/item](../internal/item/item.go) |
| [loop](loop/Loop.tla) | `Loop` and `Every` in [internal/loop](../internal/loop/loop.go) |
| [stream](stream/Stream.tla) | The scheduler in [internal/stream](../internal/stream/stream.go), with `Queue` in [internal/item](../internal/item/queue.go). [View.tla](stream/View.tla) is what users see |
| [unordered](unordered/Unordered.tla) | The same two packages for `StreamUnordered`. A result takes the next free place, and the first failure ends the stream |
| [pool](pool/Pool.tla) | `Pool` and its scheduler in [pool](../pool/scheduler.go), with `Drain` and `Keep` |
| [batch](batch/Batch.tla) | `Batcher` in [batch](../batch/batch.go), with `Drain` and `Keep` |
| [share](share/Share.tla) | `Share` in [share](../share/share.go) |
| [race](race/Race.tla) | `Run` in [internal/race](../internal/race/race.go), and [internal/contest](../internal/contest/contest.go) |
| [hedge](hedge/Hedge.tla) | `Hedge` in [guard](../guard/hedge.go), with `Contest` in [internal/contest](../internal/contest/contest.go) |
| [breaker](breaker/Breaker.tla) | `Breaker` in [guard](../guard/breaker.go) |
| [changes](changes/Changes.tla) | The order of the calls of `OnChange` in [guard](../guard/breaker.go) |
| [ratelimit](ratelimit/RateLimiter.tla) | `RateLimiter` in [guard](../guard/ratelimit.go) |

## Compare the code with a model

A model can be right while the code is wrong. So the tests named `TestXConforms` record real runs, and everystate checks that the model allows each step.

1. Call `trace.Step` in the Go code at each step of the model. Put it inside `if trace.On`, so that a normal build does not contain it. Put these calls in the file `trace.go` of the package.
2. Record the step under the lock that makes it one step. If the code has no lock, use `trace.Order`.
3. In a test file with the build tag `ticktrace`, run the code in `trace.Record`. Give the steps to `check.Conforms`.

## What a pass means

It means that the model keeps its promises at the sizes that were checked. It does not prove that the Go code has no bugs.
