# Working on tick

tick is a standalone, general-purpose Go package for structured concurrency. It belongs to no other project, so keep the names, examples and docs generic.

Read `docs/design.md` before you change the API, and `docs/research.md` before you make a claim about conc, pond or Effect.

## State

Nothing is built yet. The API in `docs/design.md` is a proposal. Settle its open questions with the owner before you write the package, and update the document when a decision is made.

## Rules

- Write normal Go: `context.Context` first, plain `error` values, small concrete types. Use Effect as inspiration for types and composition, not for its chained style.
- Every goroutine has an owner that waits for it.
- A panic is always reported. It is never only counted or dropped.
- Every fan-out has a limit that the caller chose.
- The core uses only the standard library. Ask before you add a dependency.
- Support the Go version in `go.mod`; generic methods need Go 1.27.

## Tests

- Each behavior in `docs/design.md` has a test that fails without it.
- Run everything with `go test -race ./...`.
- Use `testing/synctest` for anything that depends on time, so that tests do not sleep.
- Check for leaked goroutines in each test that starts one.
- Back each performance claim with a benchmark that reports allocations, and give the CPU count with the numbers.

## Commits

- Use Conventional Commits, such as `feat(group): cancel siblings on the first failure`.
- No AI attribution in commits or pull requests, and no emojis.
