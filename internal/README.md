# internal

These packages hold the code of `tick`, and what the public packages share. Go stops other modules from importing them.

| Package | What it does | Use it when |
|---|---|---|
| `group` | The code of `tick.Run`, `tick.RunAll`, `tick.RunJoin`, `tick.Open` with its `Close` and `Drain`, `tick.Collect`, `tick.CollectAll`, `tick.Try` and `tick.Group` | You change them, or you build something on a group |
| `item` | The code of `tick.Map`, `tick.MapAll`, `tick.ForEach` and `tick.ForEachIndex`, and the queue of a stream | You change them |
| `stream` | The code of `tick.Stream`, `tick.StreamUnordered` and `tick.StreamTasks` | You change them |
| `race` | The code of `tick.Race` | You change it |
| `loop` | The code of `tick.Loop` and `tick.Every` | You change them |
| `combine` | Only tests, of several packages together | Your test needs more than one public package |
| `core` | Runs a task, makes its errors, and ends the workers | You start a function of the user, or make an error about a task |
| `contest` | Runs copies of a task until one succeeds | You need "the first success wins". `Race` and `Hedge` use it |
| `check` | Helpers for tests | You write a test |
| `trace` | Records the steps of a scheduler for the [models](../models/README.md) | You change a scheduler |

## group, item, stream, race and loop

Why they exist: the root of the repository has only the public names and their comments. So a user finds them at once, and the code has room here.

The full comment of a function is in [tick.go](../tick.go). When you change what a function does, change that comment too.

## core

Why it exists: each public package must keep the same [contract](../docs/design.md#contract). `core` has that code once, so the packages cannot differ.

| You need to | Use |
|---|---|
| Call a function of the user | `Exec`, or `ExecTask` for a `Task`. They handle panics, `runtime.Goexit` and the hook |
| Check a limit | `CheckLimit`, or `CheckStreamLimit` if the limit also bounds unread results. Never add to a limit, because `NoLimit` is the largest `int` |
| Check a function that the program gives to a constructor or a wrapper | `CheckFunc` |
| Say that work never ran | `NotStarted` |
| Say why a context ended | `Canceled`, or `CanceledAs` to keep the words of the task |
| Ignore the end of a context, but keep a failure beside it | `BesideCancel`. Never drop an error only because it matches `context.Canceled` |
| Take one known error out of a joined one | `Without` |
| Give work the values of one caller, but not its end | `ValuesContext` |
| Compare with an error of a user | `Matches`, and not `errors.Is`, which panics if the target cannot be compared |
| Call the methods of a user's error safely | `TryMethods`, where a panic still belongs to the function that returned the error |
| Report a panic that nobody might read | `ReportAll` |
| Report an error that nobody read | `WatchError`, before `Finish`. Use `ReportLost` if you already know that the owner can be gone |
| Wait for canceled work | `WatchStuck` before the wait, and `Stop` after it. It names the tasks that ignore the cancel |
| Keep a worker alive after `runtime.Goexit` | `Keep` |
| Follow accepted work until `Shutdown` returns | `Drain`. A `Scope` does not use it, because its scheduler already counts the tasks |
| Close something after its last user has left | `Gate` |

`tick` gives some types of `core` to users, such as `Task` and `Hook`. Each exported method on such a type is public. For a helper that only tick can use, write a function.

## contest

Call `Open`, and defer `Close`. Start the copies with `Go`, or with `Run` for one copy after each delay. `Result` waits for them. Use it from one goroutine.

`finish` calls the methods of a user's error before it takes the lock. Keep it so: such a method can panic.

## check

Run each test of concurrent code in `check.Bubble`. It has a fake clock, so a test that waits one hour ends at once. It fails if a goroutine is still blocked at the end of the test.
