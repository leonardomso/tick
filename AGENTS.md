# Working on tick

tick is a general-purpose Go package for structured concurrency. It belongs to no other project, so keep names, examples and docs generic.

## Read first

- [docs/design.md](docs/design.md), **contract and decisions**: before you change behavior, add an exported name, or touch the scheduling in group.go or stream.go.
- [docs/guide.md](docs/guide.md), **combining parts**: before you change a wrapper, an error or a context, since users rely on how they fit together.
- [docs/research.md](docs/research.md), **conc, pond and Effect**: before you state anything about them.
- [docs/benchmarks.md](docs/benchmarks.md), **cost and past attempts**: before you optimise.

## Rules

- The contract in design.md holds for every line: owned goroutines, loud panics, honest cancels, chosen limits.
- Plain Go: `context.Context` first, plain `error`, small concrete types.
- The core uses only the standard library. Ask the owner before you add a dependency to any module.
- Settle a new question of API or behavior with the owner, then record it in design.md.

## Change the code

1. Write a test that is **red** for the reason you expect. Run new code in `bubble`, which has a fake clock and fails on a leaked goroutine. A task that must be running before you cancel needs `synctest.Wait()` first, or it correctly never starts.
2. Make it green. Start user code through `exec`, and reuse the helpers in errors.go and task.go, which already carry the contract.
3. Break each behavior you added, one at a time, in a copy of the directory. Done when every break turns a test red.
4. Run `go test -race -count=10 ./...` and `golangci-lint run ./...` at the root, and once in `tickotel` and `bench`. Root commands skip those two, since they are separate modules. Done when all are clean; one failure in ten is a failure.
5. Update the doc comment, and the guide or design.md if what they say has changed. Code in a document belongs in example_test.go, where it is compiled.

Back a claim about speed with `benchstat` on at least six runs of each side, with allocations and the CPU count, and add it to benchmarks.md.

## Commits

- Conventional Commits, such as `feat(group): cancel siblings on the first failure`.
- No AI attribution in commits or pull requests, and no emojis.
