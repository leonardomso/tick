-------------------------------- MODULE Hedge --------------------------------
\* guard.Hedge in guard/hedge.go, with contest.Contest in internal/contest.
\*
\* Copy 0 runs on the goroutine of the caller. Each later copy runs in the
\* function of a timer. There are two locks: h.mu (the variable mu) is over the
\* timer, and c.mu makes each step of the contest one action.
\*
\* Checked with everystate 0.4.10, with all invariants and properties:
\*   Attempts   distinct states
\*      3               30,210    Hedge.cfg, StuckHedge.cfg
\*      4              594,299    LargeHedge.cfg, and with CopiesEnd = TRUE
\*      5           11,815,774    without Ends
\*      9    -simulate num=20000 with 40 seeds, without Ends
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
Free   == -1
InStop == -2

VARIABLES
  pc,       \* what each copy does
  caller,   \* what the function that Hedge returns does, outside copy 0
  mu,       \* hedge.mu: Free, InStop, or the copy that holds it
  timers,   \* the count of the wait group hedge.timers
  last,     \* hedge.timer: the copy that the last timer starts, or 0
  closed,   \* Contest.closed
  running,  \* Contest.running
  over,     \* the context of the contest has ended
  parent,   \* the context of the caller has ended
  winners,  \* the copies that set Contest.won. A set, so that two can be seen
  fatal,    \* the copy whose panic is Contest.fatal, or -1
  panics,   \* the copies that panicked
  reported, \* the copies whose panic went to the hook
  out       \* what the call of f in each copy did

contest == <<closed, running, winners, fatal>>
vars == <<pc, caller, mu, timers, last, contest, over, parent, panics, reported, out>>

Init ==
  /\ pc = [i \in Copies |-> IF i = 0 THEN "fired" ELSE "idle"]
  /\ caller = "copy" /\ mu = Free /\ timers = 0 /\ last = 0
  /\ closed = FALSE /\ running = 0 /\ over = FALSE /\ parent = FALSE
  /\ winners = {} /\ fatal = -1 /\ panics = {} /\ reported = {}
  /\ out = [i \in Copies |-> "none"]

Goto(i, where) == pc' = [pc EXCEPT ![i] = where]

\* ---- the world outside ----

\* The caller cancels its context.
Cancel ==
  /\ ~parent /\ parent' = TRUE
  /\ UNCHANGED <<pc, caller, mu, timers, last, contest, over, panics, reported, out>>

\* Package context passes the cancel on to the context of the contest.
Pass ==
  /\ parent /\ ~over /\ over' = TRUE
  /\ UNCHANGED <<pc, caller, mu, timers, last, contest, parent, panics, reported, out>>

\* The delay has passed. The runtime starts the function of the timer.
Fire(i) ==
  /\ pc[i] = "armed" /\ Goto(i, "fired")
  /\ UNCHANGED <<caller, mu, timers, last, contest, over, parent, panics, reported, out>>

\* ---- hedge.copy ----

\* Contest.Begin returns true.
Begin(i) ==
  /\ pc[i] = "fired" /\ ((~closed /\ ~over) \/ Mistake = "late copy")
  /\ running' = running + 1
  /\ Goto(i, IF i + 1 < Attempts \/ (Mistake = "no limit" /\ i < Attempts) THEN "arm" ELSE "run")
  /\ UNCHANGED <<caller, mu, timers, last, closed, over, parent, winners, fatal, panics, reported, out>>

\* Contest.Begin returns false. For copy 0, Contest.Skip follows.
Refuse(i) ==
  /\ pc[i] = "fired" /\ (closed \/ over \/ Mistake = "refuses all")
  /\ Goto(i, "ended") /\ over' = (over \/ Mistake = "refuses all")
  /\ UNCHANGED <<caller, mu, timers, last, contest, parent, panics, reported, out>>

\* arm takes the lock. The contest is over, so it does nothing.
ArmSkip(i) ==
  /\ pc[i] = "arm" /\ mu = Free /\ over /\ Mistake /= "arm after stop"
  /\ Goto(i, "run")
  /\ UNCHANGED <<caller, mu, timers, last, contest, over, parent, panics, reported, out>>

\* arm takes the lock. The contest is not over.
ArmLock(i) ==
  /\ pc[i] = "arm" /\ mu = Free /\ (~over \/ Mistake = "arm after stop")
  /\ Goto(i, "set") /\ mu' = i
  /\ UNCHANGED <<caller, timers, last, contest, over, parent, panics, reported, out>>

\* arm starts the timer and gives the lock back.
ArmSet(i) ==
  /\ pc[i] = "set"
  /\ pc' = [pc EXCEPT ![i] = "run", ![i + 1] = "armed"]
  /\ mu' = Free /\ timers' = timers + 1 /\ last' = i + 1
  /\ UNCHANGED <<caller, contest, over, parent, panics, reported, out>>

\* f ends. A cancel is a "fail" here.
Return(i, o) ==
  /\ pc[i] = "run" /\ Goto(i, "back")
  /\ out' = [out EXCEPT ![i] = o]
  /\ panics' = IF o = "panic" THEN panics \cup {i} ELSE panics
  /\ UNCHANGED <<caller, mu, timers, last, contest, over, parent, reported>>

\* Contest.finish
Finish(i) ==
  /\ pc[i] = "back" /\ Goto(i, "idle?")
  /\ running' = running - 1
  /\ LET late == closed /\ Mistake /= "second winner" IN
     /\ winners' = IF out[i] = "ok" /\ ~late THEN winners \cup {i} ELSE winners
     /\ fatal' = IF out[i] = "panic" /\ ~late THEN i ELSE fatal
     /\ reported' = IF out[i] = "panic" /\ late /\ Mistake /= "quiet panic"
                    THEN reported \cup {i} ELSE reported
     /\ closed' = (closed \/ out[i] \in {"ok", "panic"})
     /\ over' = (over \/ (out[i] \in {"ok", "panic"} /\ Mistake /= "no cancel"))
  /\ UNCHANGED <<caller, mu, timers, last, parent, panics, out>>

\* Contest.CloseIfIdle
CloseIfIdle(i) ==
  /\ pc[i] = "idle?" /\ Goto(i, "ended")
  /\ LET idle == running = 0 /\ Mistake /= "never idle" IN
     closed' = (closed \/ idle) /\ over' = (over \/ idle)
  /\ UNCHANGED <<caller, mu, timers, last, running, parent, winners, fatal, panics, reported, out>>

\* The function of the timer ends with timers.Done.
Done(i) ==
  /\ i > 0 /\ pc[i] = "ended" /\ Goto(i, "done")
  /\ timers' = timers - 1
  /\ UNCHANGED <<caller, mu, last, contest, over, parent, panics, reported, out>>

\* ---- the caller ----

\* Copy 0 has returned, and the contest is over. After runtime.Goexit in copy 0
\* the deferred function comes at once, and does not wait for the contest.
Over ==
  /\ caller = "copy" /\ pc[0] = "ended"
  /\ out[0] = "goexit" \/ over
  /\ caller' = "stop" /\ Goto(0, "done")
  /\ UNCHANGED <<mu, timers, last, contest, over, parent, panics, reported, out>>

\* stop takes the lock.
StopLock ==
  /\ caller = "stop" /\ mu = Free
  /\ mu' = InStop /\ caller' = "stop copies"
  /\ UNCHANGED <<pc, timers, last, contest, over, parent, panics, reported, out>>

\* stop cancels the copies.
StopCopies ==
  /\ caller = "stop copies" /\ over' = TRUE /\ caller' = "stop timer"
  /\ UNCHANGED <<pc, mu, timers, last, contest, parent, panics, reported, out>>

\* stop stops the last timer if it has not fired, and gives the lock back.
StopTimer ==
  /\ caller = "stop timer" /\ mu' = Free /\ caller' = "wait"
  /\ IF last > 0 /\ pc[last] = "armed"
     THEN Goto(last, "done") /\ timers' = IF Mistake = "lost timer" THEN timers ELSE timers - 1
     ELSE UNCHANGED <<pc, timers>>
  /\ UNCHANGED <<last, contest, over, parent, panics, reported, out>>

\* timers.Wait returns, and so does Hedge. After a Goexit it reports the panic
\* of another copy, because nobody reads the result.
End ==
  /\ caller = "wait" /\ (timers = 0 \/ Mistake = "no wait")
  /\ caller' = "end"
  /\ reported' = IF out[0] = "goexit" /\ fatal >= 0 THEN reported \cup {fatal} ELSE reported
  /\ UNCHANGED <<pc, mu, timers, last, contest, over, parent, panics, out>>

Outcomes == {"ok", "fail", "panic", "goexit"}

Step(i) ==
  \/ Fire(i) \/ Begin(i) \/ Refuse(i) \/ ArmSkip(i) \/ ArmLock(i) \/ ArmSet(i)
  \/ Finish(i) \/ CloseIfIdle(i) \/ Done(i)

Next ==
  \/ Cancel \/ Pass \/ Over \/ StopLock \/ StopCopies \/ StopTimer \/ End
  \/ \E i \in Copies : Step(i) \/ \E o \in Outcomes : Return(i, o)

\* The fairness says: the goroutines run, timers fire, and f returns after a
\* cancel. The caller does not have to cancel.
Returns(i) == (over \/ CopiesEnd) /\ \E o \in Outcomes : Return(i, o)
Spec ==
  /\ Init /\ [][Next]_vars
  /\ WF_vars(Pass) /\ WF_vars(Over) /\ SF_vars(StopLock) /\ WF_vars(StopCopies) /\ WF_vars(StopTimer) /\ WF_vars(End)
  /\ \A i \in Copies :
       /\ WF_vars(Fire(i) \/ Begin(i) \/ Refuse(i) \/ ArmSet(i) \/ Finish(i) \/ CloseIfIdle(i) \/ Done(i))
       /\ SF_vars(ArmSkip(i) \/ ArmLock(i)) /\ WF_vars(Returns(i))

TypeOK ==
  /\ pc \in [Copies -> {"idle", "armed", "fired", "arm", "set", "run", "back", "idle?", "ended", "done"}]
  /\ caller \in {"copy", "stop", "stop copies", "stop timer", "wait", "end"}
  /\ mu \in {Free, InStop} \cup Copies
  /\ timers \in 0..Attempts /\ last \in Copies /\ running \in 0..(Attempts + 1)
  /\ closed \in BOOLEAN /\ over \in BOOLEAN /\ parent \in BOOLEAN
  /\ fatal \in -1..Attempts

\* ---- the promises ----

\* At most one copy decides, with a success or with a panic.
OneWinner == Cardinality(winners) + (IF fatal >= 0 THEN 1 ELSE 0) <= 1

\* Copy Attempts does not exist.
AtMostAttempts == pc[Attempts] = "idle"

\* A decided contest has ended the context of the copies.
ClosedIsOver == closed => over

\* running counts the copies between Begin and finish, so never more than Attempts.
Counted ==
  /\ running = Cardinality({i \in Copies : pc[i] \in {"arm", "set", "run", "back"}})
  /\ timers = Cardinality({i \in Copies \ {0} : pc[i] \notin {"idle", "done"}})

\* Hedge returns only after all copies and timers have ended.
Owned == caller = "end" => timers = 0 /\ \A i \in Copies : pc[i] \in {"idle", "done"}

\* After stop, no timer is left. If not, Hedge would wait for its delay.
NoTimerAfterStop == caller \in {"wait", "end"} => \A i \in Copies : pc[i] /= "armed"

\* Each panic is the result or goes to the hook.
Loud == caller = "end" => \A i \in panics : i \in reported \/ (fatal = i /\ out[0] /= "goexit")

\* If there is no result of a copy, the context of the caller has ended.
Honest == caller = "end" /\ pc[0] = "done" /\ out[0] = "none" => parent

\* A copy that begins finds no winner.
NoLateCopy == [][\A i \in Copies : pc[i] = "fired" /\ pc'[i] \in {"arm", "run"} => winners = {} /\ ~over]_vars

Ends == (over ~> caller = "end") /\ (CopiesEnd => <>(caller = "end"))
=============================================================================
