-------------------------------- MODULE Hedge --------------------------------
\* guard.Hedge in guard/hedge.go. Contest in internal/contest/contest.go does the
\* work, with the methods Run, Result and Close.
\*
\* Copy 0 runs on the goroutine of the caller. Each later copy runs in the
\* function of a timer. Each action with "lock" in its comment is one critical
\* section of Contest.mu.
\*
\* Checked with everystate 0.4.10, with all invariants and properties:
\*   Attempts   distinct states
\*      3                4,470    Hedge.cfg, StuckHedge.cfg
\*      4               49,981    LargeHedge.cfg
\*      5              592,394    without Ends
\*
\* The model leaves out: the value of the delay, because a timer can fire at any
\* moment; the order of the errors; and a hook that does not return.
EXTENDS Integers, FiniteSets

CONSTANTS
  Attempts,  \* the largest number of copies
  CopiesEnd, \* TRUE: f always returns. FALSE: f may wait until its context ends
  Mistake    \* "none", or the name of the mistake in a BrokenX.cfg

\* One more than allowed, so that a copy too many can be seen.
Copies == 0..Attempts

VARIABLES
  pc,       \* what each copy does
  caller,   \* what the function that Hedge returns does, outside copy 0
  live,     \* Contest.live
  timer,    \* Contest.timer: the copy that it starts, or 0
  closed,   \* Contest.closed
  over,     \* the context of the contest has ended
  parent,   \* the context of the caller has ended
  winners,  \* the copies that set Contest.won. A set, so that two can be seen
  fatal,    \* the copy whose panic is Contest.fatal, or -1
  panics,   \* the copies that panicked
  reported, \* the copies whose panic went to the hook
  out       \* what the call of f in each copy did

count == <<pc, live, timer, over>>
decided == <<closed, winners, fatal>>
vars == <<count, caller, decided, parent, panics, reported, out>>

Init ==
  /\ pc = [i \in Copies |-> IF i = 0 THEN "fired" ELSE "idle"]
  /\ caller = "copy" /\ live = 0 /\ timer = 0
  /\ closed = FALSE /\ over = FALSE /\ parent = FALSE
  /\ winners = {} /\ fatal = -1 /\ panics = {} /\ reported = {}
  /\ out = [i \in Copies |-> "none"]

Goto(i, where) == pc' = [pc EXCEPT ![i] = where]

\* ---- the world outside ----

\* The caller cancels its context.
Cancel ==
  /\ ~parent /\ parent' = TRUE
  /\ UNCHANGED <<count, caller, decided, panics, reported, out>>

\* Package context passes the cancel on to the context of the contest.
Pass ==
  /\ parent /\ ~over /\ over' = TRUE
  /\ UNCHANGED <<pc, live, timer, caller, decided, parent, panics, reported, out>>

\* The delay has passed. The runtime starts next, which then waits for the lock.
Fire(i) ==
  /\ pc[i] = "armed" /\ Goto(i, "fired")
  /\ UNCHANGED <<live, timer, over, caller, decided, parent, panics, reported, out>>

\* ---- the contest ----

\* What halt and leave do, as parts of the steps below. p, l and t are the values of
\* pc, live and timer before it. halt stops the timer if it has not fired.
Halts(p, l, t) ==
  LET stops == t > 0 /\ p[t] = "armed" /\ Mistake /= "timer stays" IN
  /\ over' = TRUE
  /\ pc' = IF stops THEN [p EXCEPT ![t] = "done"] ELSE p
  /\ live' = IF stops /\ Mistake /= "lost timer" THEN l - 1 ELSE l
  /\ timer' = IF stops THEN 0 ELSE t
\* leave also halts if only the timer is left. decides says that close did it before.
Leaves(p, l, t, decides) ==
  IF decides \/ (l - 1 = 1 /\ t > 0 /\ Mistake /= "never idle") THEN Halts(p, l - 1, t)
  ELSE pc' = p /\ live' = l - 1 /\ timer' = t /\ UNCHANGED over

\* begin returns true, lock. It sets the timer for the next copy.
Begin(i) ==
  /\ pc[i] = "fired" /\ (~over \/ Mistake = "late copy")
  /\ LET more == i + 1 < Attempts \/ (Mistake = "no limit" /\ i < Attempts) IN
     /\ pc' = IF more THEN [pc EXCEPT ![i] = "run", ![i + 1] = "armed"] ELSE [pc EXCEPT ![i] = "run"]
     /\ live' = live + (IF i = 0 THEN 1 ELSE 0) + (IF more THEN 1 ELSE 0)
     /\ timer' = IF more THEN i + 1 ELSE 0
  /\ UNCHANGED <<over, caller, decided, parent, panics, reported, out>>

\* begin returns false, lock. For copy 0, start then records that nothing ran.
Refuse(i) ==
  /\ pc[i] = "fired" /\ (over \/ Mistake = "refuses all")
  /\ Goto(i, "done") /\ timer' = 0
  /\ live' = IF i = 0 THEN live ELSE live - 1
  /\ over' = (over \/ Mistake = "refuses all")
  /\ UNCHANGED <<caller, decided, parent, panics, reported, out>>

\* f ends. A cancel is a "fail" here.
Return(i, o) ==
  /\ pc[i] = "run" /\ Goto(i, "back")
  /\ out' = [out EXCEPT ![i] = o]
  /\ panics' = IF o = "panic" THEN panics \cup {i} ELSE panics
  /\ UNCHANGED <<live, timer, over, caller, decided, parent, reported>>

\* finish, lock
Finish(i) ==
  LET late == closed /\ Mistake /= "second winner"
      decides == out[i] \in {"ok", "panic"} /\ ~late
      \* ReportAll runs without the lock, and the copy leaves after it.
      reports == out[i] = "panic" /\ late /\ Mistake /= "quiet panic" IN
  /\ pc[i] = "back"
  /\ IF reports THEN Goto(i, "report") /\ UNCHANGED <<live, timer, over>>
     ELSE Leaves([pc EXCEPT ![i] = "done"], live, timer, decides /\ Mistake /= "no cancel")
  /\ winners' = IF out[i] = "ok" /\ decides THEN winners \cup {i} ELSE winners
  /\ fatal' = IF out[i] = "panic" /\ decides THEN i ELSE fatal
  /\ closed' = (closed \/ decides)
  /\ UNCHANGED <<caller, parent, panics, reported, out>>

\* finish reports a panic that came too late.
Report(i) ==
  /\ pc[i] = "report" /\ Goto(i, "leave") /\ reported' = reported \cup {i}
  /\ UNCHANGED <<live, timer, over, caller, decided, parent, panics, out>>

\* leaveLate, lock
Leave(i) ==
  /\ pc[i] = "leave" /\ Leaves([pc EXCEPT ![i] = "done"], live, timer, FALSE)
  /\ UNCHANGED <<caller, decided, parent, panics, reported, out>>

\* ---- the caller ----

\* Result after its first wait, lock. With a timer, that wait ends with the context.
\* After runtime.Goexit in copy 0, Close comes at once and does not wait for that.
Halt ==
  /\ caller = "copy" /\ pc[0] = "done"
  /\ out[0] = "goexit" \/ over \/ live = 0
  /\ caller' = "wait" /\ Halts(pc, live, timer)
  /\ UNCHANGED <<decided, parent, panics, reported, out>>

\* The second wait ends, and Hedge returns. After a Goexit, Close reports the panic
\* of another copy, because nobody reads the result.
End ==
  /\ caller = "wait" /\ (live = 0 \/ Mistake = "no wait")
  /\ caller' = "end"
  /\ reported' = IF out[0] = "goexit" /\ fatal >= 0 THEN reported \cup {fatal} ELSE reported
  /\ UNCHANGED <<count, decided, parent, panics, out>>

Outcomes == {"ok", "fail", "panic", "goexit"}

Step(i) == Fire(i) \/ Begin(i) \/ Refuse(i) \/ Finish(i) \/ Report(i) \/ Leave(i)

Next ==
  \/ Cancel \/ Pass \/ Halt \/ End
  \/ \E i \in Copies : Step(i) \/ \E o \in Outcomes : Return(i, o)

\* The fairness says: the goroutines run, timers fire, and f returns after a
\* cancel. The caller does not have to cancel.
Returns(i) == (over \/ CopiesEnd) /\ \E o \in Outcomes : Return(i, o)
Spec ==
  /\ Init /\ [][Next]_vars
  /\ WF_vars(Pass) /\ WF_vars(Halt) /\ WF_vars(End)
  /\ \A i \in Copies : WF_vars(Step(i)) /\ WF_vars(Returns(i))

TypeOK ==
  /\ pc \in [Copies -> {"idle", "armed", "fired", "run", "back", "report", "leave", "done"}]
  /\ caller \in {"copy", "wait", "end"}
  /\ live \in 0..(Attempts + 1) /\ timer \in Copies
  /\ closed \in BOOLEAN /\ over \in BOOLEAN /\ parent \in BOOLEAN
  /\ fatal \in -1..Attempts

\* ---- the promises ----

\* At most one copy decides, with a success or with a panic.
OneWinner == Cardinality(winners) + (IF fatal >= 0 THEN 1 ELSE 0) <= 1

\* Copy Attempts does not exist.
AtMostAttempts == pc[Attempts] = "idle"

\* A decided contest has ended the context of the copies.
ClosedIsOver == closed => over

\* live counts the copies that run, and the one that waits for its timer.
Counted == live = Cardinality(
  {i \in Copies : pc[i] \in {"armed", "run", "back", "report", "leave"} \/ (i > 0 /\ pc[i] = "fired")})

\* Hedge returns only after all copies and timers have ended.
Owned == caller = "end" => live = 0 /\ \A i \in Copies : pc[i] \in {"idle", "done"}

\* After halt, no timer is left that has not fired. If not, Hedge would wait for its
\* delay.
NoTimerAfterStop == closed \/ caller \in {"wait", "end"} => \A i \in Copies : pc[i] /= "armed"

\* A timer waits only while a copy runs. A failure alone starts no copy.
NoIdleTimer == (\E i \in Copies : pc[i] = "armed") => \E i \in Copies : pc[i] \in {"run", "back"}

\* Each panic is the result or goes to the hook.
Loud == caller = "end" => \A i \in panics : i \in reported \/ (fatal = i /\ out[0] /= "goexit")

\* If there is no result of a copy, the context of the caller has ended.
Honest == caller = "end" /\ pc[0] = "done" /\ out[0] = "none" => parent

\* A copy that begins finds no winner.
NoLateCopy == [][\A i \in Copies : pc[i] = "fired" /\ pc'[i] = "run" => winners = {} /\ ~over]_vars

Ends == (over ~> caller = "end") /\ (CopiesEnd => <>(caller = "end"))
=============================================================================
