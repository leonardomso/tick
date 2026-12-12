-------------------------------- MODULE Loop --------------------------------
\* Loop and Every in internal/loop/loop.go: calls that repeat, a budget of panics,
\* and due times.
\*
\* The goroutine of the loop is alone, but the clock and the end of the context can
\* come between any two of its steps.
\*
\* Checked with everystate 0.4.10. The number is that of distinct states.
\*
\*   Loop          4 calls,  8 units of time, 2 panics, backoff 2       55,119
\*   Every         the same, with an interval of 3                      16,233
\*   LargeLoop     8 calls, 30 units of time, 3 panics, backoff 5   16,251,220
\*   LargeEvery    the same, with an interval of 3                   8,275,738
\*
\* Also 24 other settings of 6 calls and 14 units of time, with 17,970 to 592,096
\* states: an interval of 0 to 3, 0, 1 or 3 panics, and ResetAfter 0 or 4.
EXTENDS Integers

CONSTANTS
  MaxCalls,   \* bounds the model: the last call returns ErrStop
  MaxTime,    \* bounds the clock
  MaxPanics,  \* RestartPolicy.MaxPanics
  Backoff,    \* the wait after a panic. The code shortens it by up to one half
  ResetAfter, \* RestartPolicy.ResetAfter
  Interval,   \* the interval of Every, or 0 for Loop
  Mistake     \* "none", or the mistake of a Broken config

VARIABLES
  now,     \* the clock
  ended,   \* the context has ended
  step,    \* the next step of the goroutine
  n,       \* schedule.n
  wake,    \* when the wait ends
  panics,  \* panics: the count for the budget
  last,    \* last: the time of the last panic, or -1
  stop,    \* stop: the function returned ErrStop
  result,  \* the error that the group gets: "none", "error" or "panic"
  \* Only for the promises.
  calls,   \* number of calls
  at,      \* time of the last call
  least,   \* earliest time of the next call, because of the backoff
  seen,    \* number of panics
  reports  \* number of panics that the hook got

vars == <<now, ended, step, n, wake, panics, last, stop, result, calls, at, least, seen, reports>>

Max(a, b) == IF a > b THEN a ELSE b
CeilDiv(a, b) == (a + b - 1) \div b

Init ==
  /\ now = 0 /\ ended = FALSE /\ step = "top"
  /\ n = 0 /\ wake = 0 /\ panics = 0 /\ last = -1 /\ stop = FALSE /\ result = "none"
  /\ calls = 0 /\ at = -1 /\ least = 0 /\ seen = 0 /\ reports = 0

Tick   == now < MaxTime /\ step # "done" /\ now' = now + 1
          /\ UNCHANGED <<ended, step, n, wake, panics, last, stop, result, calls, at, least, seen, reports>>
Cancel == ~ended /\ step # "done" /\ ended' = TRUE
          /\ UNCHANGED <<now, step, n, wake, panics, last, stop, result, calls, at, least, seen, reports>>

\* loop: "for ctx.Err() == nil", and then core.Exec calls the function.
Top ==
  /\ step = "top"
  /\ IF ended /\ Mistake # "ignores the cancel"
       THEN step' = "done" /\ UNCHANGED <<calls, at>>
       ELSE step' = "calls" /\ calls' = calls + 1 /\ at' = now
  /\ UNCHANGED <<now, ended, n, wake, panics, last, stop, result, least, seen, reports>>

\* schedule.wait for Every, and core.Sleep for Loop, up to the wait itself
Plan(backoff) ==
  /\ step' = "waits"
  /\ least' = now + backoff
  /\ IF Interval = 0 THEN wake' = now + backoff /\ UNCHANGED n
     ELSE LET next == IF Mistake = "calls twice" THEN n ELSE n + 1
              due  == Max(next, CeilDiv(now + backoff, Interval)) IN
          /\ n' = due
          /\ wake' = IF Mistake = "drifts" THEN now + Interval ELSE due * Interval

\* The function returns nil.
Returns ==
  /\ step = "calls" /\ calls < MaxCalls
  /\ Plan(0)
  /\ UNCHANGED <<now, ended, panics, last, stop, result, calls, at, seen, reports>>

\* The function returns ErrStop.
Stops ==
  /\ step = "calls"
  /\ stop' = TRUE /\ step' = "done"
  /\ UNCHANGED <<now, ended, n, wake, panics, last, result, calls, at, least, seen, reports>>

\* The function returns an error, or calls runtime.Goexit. The error of the context
\* is a normal end.
Fails ==
  /\ step = "calls"
  /\ step' = "done"
  /\ result' \in (IF ended THEN {"error", "none"} ELSE {"error"})
  /\ UNCHANGED <<now, ended, n, wake, panics, last, stop, calls, at, least, seen, reports>>

\* The function panics. Or it returns ErrStop, and then TaskEnd panics.
Panics(afterStop) ==
  /\ step = "calls" /\ (calls < MaxCalls \/ afterStop)
  /\ stop' = afterStop
  /\ seen' = seen + 1
  /\ last' = now
  /\ LET old == IF ResetAfter > 0 /\ (last = -1 \/ now - last >= ResetAfter) THEN 0 ELSE panics
         over == IF Mistake = "one too many" THEN old > MaxPanics ELSE old + 1 > MaxPanics IN
     /\ panics' = old + 1
     /\ IF over THEN step' = "done" /\ result' = "panic" ELSE step' = "reports" /\ UNCHANGED result
  /\ UNCHANGED <<now, ended, n, wake, calls, at, least, reports>>

\* core.ReportAll, and then the wait
Reports ==
  /\ step = "reports"
  /\ reports' = IF Mistake = "hides a panic" THEN reports ELSE reports + 1
  /\ IF stop /\ Mistake # "forgets the stop" THEN step' = "done" /\ UNCHANGED <<n, wake, least>>
     ELSE \E b \in (Backoff - Backoff \div 2)..Backoff : Plan(IF Mistake = "no backoff" THEN 0 ELSE b)
  /\ UNCHANGED <<now, ended, panics, last, stop, result, calls, at, seen>>

\* The timer fires, or the context ends.
Wakes ==
  /\ step = "waits" /\ (now >= wake \/ (ended /\ Mistake # "sleeps on"))
  /\ step' = "top"
  /\ UNCHANGED <<now, ended, n, wake, panics, last, stop, result, calls, at, least, seen, reports>>

Program == Top \/ Returns \/ Stops \/ Fails \/ Panics(TRUE) \/ Panics(FALSE) \/ Reports \/ Wakes
Next == Program \/ Tick \/ Cancel

\* The function returns at some time, and the context ends at some time.
Spec == Init /\ [][Next]_vars /\ WF_vars(Program) /\ WF_vars(Cancel)

--------------------------------------------------------------------------------
\* The promises.

TypeOK ==
  /\ now \in 0..MaxTime /\ calls \in 0..MaxCalls /\ n \in Nat /\ panics \in 0..(MaxPanics + 1)
  /\ step \in {"top", "calls", "reports", "waits", "done"}

\* The loop survives MaxPanics panics, and the next one fails the group.
Budget ==
  /\ result = "panic" => panics = MaxPanics + 1
  /\ step # "done" => panics <= MaxPanics

\* Loud panics: each one reaches the hook, or it is the error of the group.
NoHiddenPanic == step = "done" => seen = reports + (IF result = "panic" THEN 1 ELSE 0)

\* A start after ErrStop or after the end of the context
NoCallAfterStop   == [][stop => calls' = calls]_vars
NoCallAfterCancel == [][ended => calls' = calls]_vars

\* Every waits only for a due time, start + n * interval, however long the calls take.
OnSchedule == step = "waits" /\ Interval > 0 => wake = n * Interval

\* Each due time has at most one call.
OncePerTime == [][step # "waits" /\ step' = "waits" /\ Interval > 0 => n' > n]_vars

\* The next call is not before the end of the backoff.
BackoffKept == [][calls' > calls => now >= least]_vars
\* The wait after a panic is at least half of the backoff.
FullBackoff == [][step = "reports" /\ step' = "waits" => wake' >= now + (Backoff - Backoff \div 2)]_vars

\* A cancel and ErrStop are a normal end, also during a wait.
Ends == <>(step = "done")
=============================================================================
