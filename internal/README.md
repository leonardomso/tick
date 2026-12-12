# internal

These packages hold what the public packages share. Go stops other modules from importing them.

| Package | What it does | Use it when |
|---|---|---|
| `core` | Runs a task, makes its errors, and ends the workers | You start a function of the user, or make an error about a task |
| `contest` | Runs copies of a task until one succeeds | You need "the first success wins". `Race` and `Hedge` use it |
| `check` | Helpers for tests | You write a test |

## core

Why it exists: each public package must keep the same [contract](../docs/design.md#contract). `core` has that code once, so the packages cannot differ.

| You need to | Use |
|---|---|
| Call a function of the user | `Exec`, or `ExecTask` for a `Task`. They handle panics, `runtime.Goexit` and the hook |
| Say that work never ran | `NotStarted` |
| Say why a context ended | `Canceled` |
| Report a panic that nobody might read | `ReportAll` |
| Keep a worker alive after `runtime.Goexit` | `Keep` |
| Wait for the last work in `Shutdown` | `Drain` |
| Close something after its last user has left | `Gate` |

`tick` gives some types of `core` to users, such as `Task` and `Hook`. Each exported method on such a type is public. For a helper that only tick can use, write a function.

## contest

Call `Open`, then for each copy `Begin` and `Run`. Call `Result` after all copies have ended. The caller decides when a copy starts, and waits for the copies.

## check

Run each test of concurrent code in `check.Bubble`. It has a fake clock, so a test that waits one hour ends at once. It fails if a goroutine is still blocked at the end of the test.
