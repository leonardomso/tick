# Release a new version

You merged a fix, and your users need it. You must choose a version, write the list of changes, and create the tag. [release-please](https://github.com/googleapis/release-please) does this work. You only merge one pull request.

## Make a release

1. Push your commits to `main`, as always. After the checks pass, GitHub opens the pull request `chore: release main`, or updates it.
2. Read the pull request. It shows each new version and its changes. It is safe to leave it open and to push more commits.
3. Click "Approve workflows to run" in the pull request. GitHub waits for this click, because a workflow opened the pull request.
4. When the checks are green, merge it with "Squash and merge". GitHub asks you to confirm that you bypass the rules, because only admins can update `main`. In a terminal, use `gh pr merge --squash --admin`. The checks run again on `main`. Then GitHub creates the tag and the release.

The release is complete when the job `release` is green and [pkg.go.dev](https://pkg.go.dev/github.com/leonardomso/tick) shows the new version. That page can need some minutes.

A tag is created only by the run that tested its commit. So a version has always passed the checks.

## Who can make a release

Only an admin of the repository. A release starts with a merge into `main`, and only admins can update `main`. Everybody else sends a pull request from a fork.

| Rule on GitHub | What it stops |
|---|---|
| Only admins update main | A merge or a push by somebody else |
| main keeps its history | A force push to `main`, and its deletion, also by an admin |
| Release tags never change | A tag that moves or disappears, also by an admin |
| Immutable releases | A change to the files of a release |
| Allowed actions | An action that is not from GitHub or on the list, or that has no full commit hash |

**Give nobody the role "Write".** GitHub cannot limit who creates a new tag in a personal repository, and a person with that role can create one. Contributors do not need it.

If you add an action to [ci.yml](../.github/workflows/ci.yml), first add it to the list under Settings, Actions, General.

## How your commits choose the version

The type of each commit decides:

| Commit | Before v1.0.0 | From v1.0.0 |
|---|---|---|
| `fix`, `perf` | 0.1.0 to 0.1.1 | 1.0.0 to 1.0.1 |
| `feat` | 0.1.0 to 0.2.0 | 1.0.0 to 1.1.0 |
| With `!`, such as `feat(pool)!:` | 0.1.0 to 0.2.0 | 1.0.0 to 2.0.0 |
| `docs`, `test`, `refactor`, `ci` and others | No release | No release |

Add the `!` if the code of a user can stop compiling, or if it behaves differently. The list of changes then shows it at the top.

To choose the version yourself, add a line to the message of a commit that changes a file of the module:

```
Release-As: 1.0.0
```

The line counts for each module that the commit changes. An empty commit does not work for `tick`.

From v2.0.0, Go also needs the version in the module path, such as `github.com/leonardomso/tick/v2`.

## Two modules, two versions

| Module | Tag | Its commits |
|---|---|---|
| `tick` | `v0.1.0` | All, except those that change only `tickotel`, `bench`, `models`, `docs` or `.github` |
| `tickotel` | `tickotel/v0.1.0` | Those that change `tickotel` |

One pull request releases both. It also writes the new version of tick into [tickotel/go.mod](../tickotel/go.mod). `bench` has no release.

## Repair a release that did not finish

You merged the pull request, but the checks on `main` failed. There is no tag, and no new release pull request opens.

- **The failure was by chance**, such as a network error: run the failed jobs of that commit again. The release then continues.
- **The code is wrong**: follow these steps.
  1. Undo the merge with `git revert`. Use the message `chore: undo the failed release`, because the type `revert` makes a release of its own.
  2. Fix the code on `main`.
  3. Remove the label `autorelease: pending` from the merged pull request.
  4. Run the job `release-pull-request` again. It opens a new pull request for the same version.

## Repair a bad release

A version is permanent, because the Go proxy keeps a copy. Do not move or delete its tag.

1. Fix the code, and release a new version.
2. If nobody should use the bad version, add a `retract` line to `go.mod` in the same release. Then `go get` warns its users.

Reference: [retract](https://go.dev/ref/mod#go-mod-file-retract)

## Where the settings are

| File | Content |
|---|---|
| [release-please-config.json](../release-please-config.json) | The rules for versions and tags |
| [.release-please-manifest.json](../.release-please-manifest.json) | The last version of each module. Only release-please changes it |
| [ci.yml](../.github/workflows/ci.yml) | The jobs `release` and `release-pull-request`, which run after all the checks |

- **Give the root module no `package-name`.** With one, release-please opens the pull request but creates no tag when only `tick` changes. We tested this with version 17.12.0.
- **Allow the pull request in GitHub.** Under Settings, Actions, General, turn on "Allow GitHub Actions to create and approve pull requests".
