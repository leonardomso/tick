# How to work on tick

tick is a general Go package for structured concurrency. It belongs to no other project, so keep names, examples and documents general.

## Read first

- [docs/design.md](docs/design.md), the **contract and the decisions**: before you change behavior, add an exported name, or change the scheduling in `internal/group` or `internal/stream`.
- [docs/guide.md](docs/guide.md), how parts **combine**: before you change a wrapper, an error or a context.
- [internal/README.md](internal/README.md), the **shared helpers**: before you start a goroutine, call a function of the user, or write a test.
- [docs/research.md](docs/research.md), facts about **conc, pond and Effect**: before you write about them.
- [docs/benchmarks.md](docs/benchmarks.md), **cost and past attempts**: before you make something faster.
- [GLOSSARY.md](GLOSSARY.md), the **words** of the project: before you name something or write a document.

## Where code goes

- **`tick`, at the root**: only the public names, their full comments, and the examples. Each function calls a package in `internal/`.
- **`internal/group`, `stream`, `race`, `loop`**: the code of those functions, with its tests. They never import `tick`. Their tests do, because they test what users see.
- **`pool`, `batch`, `share`, `guard`**: one area each. They import `tick`. `tick` never imports them.
- **`internal/core`, `contest`, `check`**: code that two packages need.
- **tick.go**: an alias and a full comment for each type of `internal/core` that users see.
- **Tests**: in the package that they test. A test of several packages goes in `internal/combine`. An example of `tick`, or of several packages, goes in example_test.go.

## Rules

- Each line keeps the contract in design.md: owned goroutines, loud panics, honest cancels, chosen limits.
- Write plain Go: `context.Context` first, plain `error`, small concrete types.
- tick uses only the standard library. Ask the owner before you add a dependency to any module.
- Ask the owner about a new question of API or behavior. Then write the answer in design.md.

## Change the code

1. Write a test that is **red** for the reason that you expect. Use `check.Bubble`. If a task must run before you cancel, call `synctest.Wait()` first.
2. Make it **green**. Start each function of the user through `core.Exec`.
3. **Break** each behavior that you added, one at a time, in a copy of the directory. Run `go test ./...` there. Done when each break makes a test red.
4. Run `go test -race -count=10 ./...` and `golangci-lint run ./...` at the root. Run both once in `tickotel` and in `bench`, which are separate modules. Done when all are clean. One failure in ten runs is a failure. GitHub runs the same checks on each push to main and on each pull request.
5. Update the doc comment, the README of the package, and each document that says something different now.

For a claim about speed, use `benchstat` with at least six runs of each side. Add the result to benchmarks.md, with the allocations and the number of CPUs.

## Lint

.golangci.yml has every linter on. Each one that is off has its reason there.

- First run `golangci-lint run --fix ./...`, and then fix the rest in the code.
- If a report is wrong for one line, add `//nolint:name // reason` to it.
- If a linter is wrong for the whole project, ask the owner before you turn it off.

## Write documents

Write for a reader who knows Go but speaks English as a second language.

- Use short sentences: at most 25 words, with one idea each.
- Use common words and the active voice. Use the same word for the same thing, from the glossary.
- Say what to do. Say why in one sentence.
- Put choices and settings in a table, and steps in a numbered list.
- Use this order in the README of a package: what it is, why, when, an example, the settings, the errors, the rules.
- The doc comment has the exact behavior. The README links to it and does not repeat the details.
- Copy the Go code of a document from a test file. `TestDocuments` fails if the two differ, or if a link is broken.

## Commits

- Use Conventional Commits, such as `feat(group): cancel siblings on the first failure`.
- Add no AI attribution to commits or pull requests, and no emojis.
