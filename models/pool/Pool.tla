-------------------------------- MODULE Pool --------------------------------
\* pool.Pool in pool/pool.go and its scheduler in pool/scheduler.go, with Drain and
\* Keep in internal/core/worker.go.
\*
\* Every state was checked with everystate 0.4.10 at these sizes. "ends" is with
\* TasksEnd, OthersEnd and, if there is a Shutdown, ShutdownEnds. The others are with
\* the invariants, CallersInOrder and AnswerFirst.
\*
\*   tasks (Try, Cancelable, Stuck)  keys  workers  queue  Shutdowns  distinct states
\*   2 (1, 1, 0)                     2     1        1      2              93,048  ends, Pool.cfg
\*   4 (0, 0, 1)                     2     2        1      0              30,199  ends, PoolKeys.cfg
\*   4 (0, 0, 0)                     2+2   2        0      0              53,410  ends, PoolTwoKeys.cfg
\*   2 (0, 1, 1)                     2     2        1      1              22,818  ends, PoolStop.cfg
\*   3 (1, 1, 0)                     2     2        1      1             566,702  ends, LargePool.cfg
\*   5 (0, 1, 1)                     2+2   2        1      0           1,047,408  ends, LargePoolCallers.cfg
\*   4 (1, 1, 0)                     3     2        1      1           9,824,032  LargePoolKeys.cfg
\*   3 (0, 2, 1)                     2     2        1      2          16,528,464  LargePoolStop.cfg
\*
\* "2+2" is two keys with two tasks each.
EXTENDS Naturals, Integers, Sequences, FiniteSets

CONSTANTS
  Tasks,      \* each task is one call of Go, GoKey, TryGo or TryGoKey
  Keys,       \* each key is the set of its tasks; a task without a key is in none
  Try,        \* the tasks that come through TryGo or TryGoKey
  Cancelable, \* the tasks whose context can end
  Stuck,      \* the tasks whose function ends only after a cancel
  Workers,    \* the number of workers
  Queue,      \* the places in the queue
  Shutdowns,  \* each one is a call of Shutdown
  Mistake     \* "none", or the mistake of a Broken*.cfg

VARIABLES
  \* the caller of each task
  pc,         \* where the caller is
  ended,      \* the tasks whose context has ended
  \* the scheduler, under its lock
  ready, behind, callers, closed, idle, coming,
  \* the workers
  wpc,        \* where the worker is
  held,       \* the task of the worker, or NoTask
  registered, \* the workers with a context that Shutdown can reach
  hit,        \* the tasks whose own context the pool canceled
  live,
  \* the drain
  canceled,   \* Drain.Ctx has ended
  forced,     \* a Shutdown ended it, because it could not wait
  cut, idleCloses,
  \* the calls of Shutdown
  spc,        \* where the call is
  late,       \* the calls whose context has ended
  at,         \* the next worker that the call stops
  result,
  \* what happened, for the properties
  started, finished, \* how often the function started, and the task got a result
  outcome,
  ahead       \* for each task, those of its key that came into the queue before it

callerVars   == <<pc, ended>>
schedVars    == <<ready, behind, callers, closed, idle, coming, ahead>>
runVars      == <<registered, hit, live>>
workerVars   == <<wpc, held, runVars>>
drainVars    == <<canceled, forced, cut, idleCloses>>
shutdownVars == <<spc, late, at, result>>
taskVars     == <<started, finished, outcome>>
vars == <<callerVars, schedVars, workerVars, drainVars, shutdownVars, taskVars>>

NoTask == "no task"
Spares == IF Mistake = "spare" THEN 1 ELSE 0
Ids    == 1..(Workers + Spares)

\* All workers are on their way at first. A worker that has not started yet, and one
\* that waits for the condition, are both asleep. coming says how many of them will
\* look, and the model lets any of them be the one.
Init ==
  /\ pc = [t \in Tasks |-> "new"] /\ ended = {}
  /\ ready = <<>> /\ behind = <<>> /\ callers = <<>> /\ closed = FALSE
  /\ idle = 0 /\ coming = Workers + Spares
  /\ ahead = [t \in Tasks |-> {}]
  /\ wpc = [w \in Ids |-> "asleep"] /\ held = [w \in Ids |-> NoTask]
  /\ registered = {} /\ hit = {} /\ live = Workers + Spares
  /\ canceled = FALSE /\ forced = FALSE /\ cut = FALSE /\ idleCloses = 0
  /\ spc = [s \in Shutdowns |-> "new"] /\ late = {}
  /\ at = [s \in Shutdowns |-> 1] /\ result = [s \in Shutdowns |-> "none"]
  /\ started = [t \in Tasks |-> 0] /\ finished = [t \in Tasks |-> 0]
  /\ outcome = [t \in Tasks |-> "none"]

WGoto(w, where) == wpc' = [wpc EXCEPT ![w] = where]
Finish(t, how) ==
  /\ finished' = [finished EXCEPT ![t] = @ + 1]
  /\ outcome' = [outcome EXCEPT ![t] = how]
  /\ UNCHANGED started

-----------------------------------------------------------------------------
\* The scheduler. Each function gets the lists, because a step can change them more
\* than once.

Max(a, b)  == IF a > b THEN a ELSE b
SetOf(s)   == {s[i] : i \in DOMAIN s}
Without(s, t) == SelectSeq(s, LAMBDA u : u # t)

\* The tasks that must run one after another with t.
Same(t) == IF \E k \in Keys : t \in k THEN CHOOSE k \in Keys : t \in k ELSE {t}

\* active has the tasks in ready and those of the workers.
Busy(t, active) == Same(t) \cap active # {}

Active      == SetOf(ready) \cup {held[w] : w \in Ids}
Free        == Cardinality({w \in Ids : wpc[w] = "asleep"})
Waiting(r, b, free) == Len(b) + Max(0, Len(r) - free)
Place(r, b, free)   == Waiting(r, b, free) < IF Mistake = "one more" THEN Queue + 1 ELSE Queue

\* A task can wait in a place, or run on a free worker if its key is not busy.
Fits(t, r, b, free, active) == Place(r, b, free) \/ (Len(r) < free /\ ~Busy(t, active))

\* accept puts t in r, or behind an earlier task of its key.
IsBehind(t, active) == Busy(t, active) /\ Mistake # "no key"
AcceptR(t, r, active) == IF IsBehind(t, active) THEN r ELSE Append(r, t)
AcceptB(t, b, active) == IF IsBehind(t, active) THEN Append(b, t) ELSE b
NoteAhead(t, b, active) == ahead' = [ahead EXCEPT ![t] = (Same(t) \cap (active \cup SetOf(b))) \ {t}]

\* call, with r after the change. Only the code knows if the last task was tiny, so a
\* second worker can be called or not. The first one must be called.
Call(r, i, c, calls) ==
  /\ calls => i > 0 /\ c < Len(r)
  /\ (i > 0 /\ c = 0 /\ r # <<>>) => (calls \/ Mistake = "no chain")
  /\ idle' = IF calls THEN i - 1 ELSE i
  /\ coming' = IF calls THEN c + 1 ELSE c

-----------------------------------------------------------------------------
\* submit, in the goroutine of the caller

\* The look at ctx.Err().
CheckCaller(t, ok) ==
  /\ pc[t] = "new" /\ ok = (t \notin ended)
  /\ pc' = [pc EXCEPT ![t] = IF ok THEN "open" ELSE "out"]
  /\ IF ok THEN UNCHANGED taskVars ELSE Finish(t, "refused")
  /\ UNCHANGED <<ended, schedVars, workerVars, drainVars, shutdownVars>>

\* The step under the lock. A caller of Go that finds no room can let others run and
\* look once more. This changes nothing, so it is no step here.
Submit(t, how, calls) ==
  LET fits == Fits(t, ready, behind, Free, Active) IN
  /\ pc[t] = "open"
  /\ how = IF closed THEN "closed" ELSE IF fits THEN "in" ELSE IF t \in Try THEN "full" ELSE "waiting"
  /\ pc' = [pc EXCEPT ![t] = IF how \in {"closed", "full"} THEN "out" ELSE how]
  /\ IF how \in {"closed", "full"} THEN Finish(t, "refused") ELSE UNCHANGED taskVars
  /\ IF how = "in"
     THEN /\ ready' = AcceptR(t, ready, Active) /\ behind' = AcceptB(t, behind, Active)
          /\ NoteAhead(t, behind, Active)
          /\ Call(ready', idle, coming, calls)
     ELSE ~calls /\ UNCHANGED <<ready, behind, idle, coming, ahead>>
  /\ callers' = IF how = "waiting" THEN Append(callers, t) ELSE callers
  /\ UNCHANGED <<ended, closed, workerVars, drainVars, shutdownVars>>

\* The context ends before there is an answer.
GiveUp(t) ==
  /\ pc[t] = "waiting" /\ t \in ended /\ t \in SetOf(callers)
  /\ callers' = IF Mistake = "stay" THEN callers ELSE Without(callers, t)
  /\ pc' = [pc EXCEPT ![t] = "out"] /\ Finish(t, "refused")
  /\ UNCHANGED <<ended, ready, behind, closed, idle, coming, ahead, workerVars, drainVars, shutdownVars>>

\* A caller that Shutdown refused goes on.
Answer(t) ==
  /\ pc[t] = "refused"
  /\ pc' = [pc EXCEPT ![t] = "out"] /\ Finish(t, "refused")
  /\ UNCHANGED <<ended, schedVars, workerVars, drainVars, shutdownVars>>

\* The owner of the context ends it. After the task has ended, nobody looks, and
\* the model does not keep it.
EndContext(t) ==
  /\ t \in Cancelable \ ended
  /\ ended' = IF finished[t] = 0 THEN ended \cup {t} ELSE ended
  /\ UNCHANGED <<pc, schedVars, workerVars, drainVars, shutdownVars, taskVars>>

-----------------------------------------------------------------------------
\* A worker: next, run and settle

\* next. It ends the task of w, admits one caller, and takes a task. got is that task,
\* or "sleep" or "end". who is the caller, or "nobody".
\*
\* The code does not look at each caller each time. It remembers those who wait for a
\* busy key. The result is the same: the first one for whom there is room.
Next1(w, got, who, calls) ==
  LET back    == wpc[w] = "settled"
      old     == held[w]
      others  == SetOf(ready) \cup {held[v] : v \in Ids \ {w}}
      mine    == IF back THEN {i \in DOMAIN behind : behind[i] \in Same(old)} ELSE {}
      heir    == {behind[i] : i \in {i \in mine : \A j \in mine : i <= j}}  \* at most one task
      r1      == IF heir = {} \/ Mistake \in {"no heir", "late heir"} THEN ready ELSE Append(ready, CHOOSE t \in heir : TRUE)
      b1      == IF Mistake = "late heir" THEN behind ELSE SelectSeq(behind, LAMBDA t : t \notin heir)
      active1 == others \cup heir
      free1   == IF back THEN Free + 1 ELSE Free
      open    == IF ~back \/ callers = <<>> THEN {}
                 ELSE IF Place(r1, b1, free1) THEN {1}
                 ELSE IF Len(r1) < free1 /\ Mistake # "only places"
                      THEN {i \in DOMAIN callers : ~Busy(callers[i], active1)
                                                   /\ (Mistake = "only the first" => i = 1)}
                      ELSE {}
      first   == IF Mistake = "last caller" THEN {i \in open : \A j \in open : i >= j}
                                           ELSE {i \in open : \A j \in open : i <= j}
      new     == {callers[i] : i \in first}                                 \* at most one task
      c       == CHOOSE t \in new : TRUE
      r2      == IF new = {} THEN r1 ELSE AcceptR(c, r1, active1)
      b2      == IF new = {} THEN b1 ELSE AcceptB(c, b1, active1)
      come    == IF back THEN coming ELSE coming - 1
  IN
  /\ back \/ (wpc[w] = "asleep" /\ coming > 0)
  /\ who = IF new = {} THEN "nobody" ELSE c
  /\ callers' = IF new = {} THEN callers ELSE Without(callers, c)
  /\ pc' = IF new = {} THEN pc ELSE [pc EXCEPT ![c] = "in"]
  /\ IF new = {} THEN UNCHANGED ahead ELSE NoteAhead(c, b1, active1)
  /\ behind' = b2
  /\ IF r2 = <<>>
     THEN /\ got = IF closed THEN "end" ELSE "sleep"
          /\ ~calls
          /\ WGoto(w, IF closed THEN "end" ELSE "asleep") /\ held' = [held EXCEPT ![w] = NoTask]
          /\ ready' = r2 /\ coming' = come /\ idle' = IF closed THEN idle ELSE idle + 1
     ELSE /\ got = Head(r2)
          /\ WGoto(w, "took") /\ held' = [held EXCEPT ![w] = Head(r2)]
          /\ ready' = Tail(r2)
          /\ Call(Tail(r2), idle, come, calls)
  /\ UNCHANGED <<ended, closed, runVars, drainVars, shutdownVars, taskVars>>

\* Work returns. The last worker to leave the Drain closes idle.
Gone(w) ==
  /\ wpc[w] = "end"
  /\ WGoto(w, "gone")
  /\ live' = live - 1
  /\ idleCloses' = IF live = 1 \/ Mistake = "idle" THEN idleCloses + 1 ELSE idleCloses
  /\ UNCHANGED <<callerVars, schedVars, held, registered, hit, canceled, forced, cut, shutdownVars, taskVars>>

\* The look at t.ctx.Err().
CheckTask(w, ok) ==
  /\ wpc[w] = "took" /\ ok = (held[w] \notin ended)
  /\ IF ok THEN WGoto(w, "checked") /\ UNCHANGED taskVars
           ELSE WGoto(w, "settled") /\ Finish(held[w], "refused")
  /\ UNCHANGED <<callerVars, schedVars, held, runVars, drainVars, shutdownVars>>

\* Drain.Start. A task whose context cannot end starts at once.
CheckDrain(w, ok) ==
  /\ wpc[w] = "checked" /\ ok = ~canceled
  /\ IF ok
     THEN /\ WGoto(w, IF held[w] \in Cancelable THEN "ready" ELSE "running")
          /\ started' = [started EXCEPT ![held[w]] = @ + 1]
          /\ UNCHANGED <<finished, outcome, cut>>
     ELSE /\ WGoto(w, "settled") /\ Finish(held[w], "dropped")
          /\ cut' = (cut \/ Mistake # "forget")
  /\ UNCHANGED <<callerVars, schedVars, held, runVars, canceled, forced, idleCloses, shutdownVars>>

\* w.register.
Register(w) ==
  /\ wpc[w] = "ready"
  /\ registered' = registered \cup {w}
  /\ WGoto(w, "registered")
  /\ UNCHANGED <<callerVars, schedVars, held, hit, live, drainVars, shutdownVars, taskVars>>

\* The second look at Drain.Ctx: Shutdown may have missed the new context.
CheckAgain(w, ok) ==
  /\ wpc[w] = "registered" /\ ok = ~canceled
  /\ hit' = IF ok \/ Mistake = "no second look" THEN hit ELSE hit \cup {held[w]}
  /\ WGoto(w, "running")
  /\ UNCHANGED <<callerVars, schedVars, held, registered, live, drainVars, shutdownVars, taskVars>>

\* The pool has canceled the context that the function of t got.
PoolCanceled(t) == t \in hit \/ (t \notin Cancelable /\ canceled)

\* The function returns "ok", fails for a reason of its own, calls Goexit, or
\* stops because the pool canceled it.
FunctionEnds(w, how) ==
  /\ wpc[w] = "running"
  /\ held[w] \in Stuck => held[w] \in ended \/ PoolCanceled(held[w])
  /\ how = "stopped" => PoolCanceled(held[w])
  /\ outcome' = [outcome EXCEPT ![held[w]] = how]
  /\ WGoto(w, IF held[w] \in Cancelable THEN "returned" ELSE "settling")
  /\ UNCHANGED <<callerVars, schedVars, held, runVars, drainVars, shutdownVars, started, finished>>

\* w.unregister, deferred.
Unregister(w) ==
  /\ wpc[w] = "returned"
  /\ registered' = registered \ {w}
  /\ WGoto(w, "settling")
  /\ UNCHANGED <<callerVars, schedVars, held, hit, live, drainVars, shutdownVars, taskVars>>

\* settle: Drain.End, and then the result becomes visible. After a Goexit, Keep starts
\* a new goroutine for the worker. It knows the task of the old one, so it is one step
\* for both.
Settle(w, failed) ==
  LET t == held[w] IN
  /\ wpc[w] = "settling" /\ failed = (outcome[t] # "ok")
  /\ cut' = (cut \/ (canceled /\ (failed \/ Mistake = "note all")))
  /\ Finish(t, outcome[t])
  /\ WGoto(w, IF outcome[t] = "goexit" /\ Mistake = "no new worker" THEN "dead" ELSE "settled")
  /\ UNCHANGED <<callerVars, schedVars, held, runVars, canceled, forced, idleCloses, shutdownVars>>

-----------------------------------------------------------------------------
\* Shutdown and Drain.Await

SGoto(s, where) == spc' = [spc EXCEPT ![s] = where]

\* close. A second call finds no caller and no worker that sleeps.
Close(s) ==
  /\ spc[s] = "new"
  /\ closed' = TRUE
  /\ callers' = <<>>
  /\ pc' = [t \in Tasks |-> IF t \in SetOf(callers) THEN "refused" ELSE pc[t]]
  /\ IF Mistake = "wake nobody" THEN UNCHANGED <<idle, coming>> ELSE idle' = 0 /\ coming' = coming + idle
  /\ SGoto(s, "closed")
  /\ UNCHANGED <<ended, ready, behind, ahead, workerVars, drainVars, late, at, result, taskVars>>

\* The call comes to the select.
Await(s) ==
  /\ spc[s] = "closed"
  /\ SGoto(s, "waiting")
  /\ UNCHANGED <<callerVars, schedVars, workerVars, drainVars, late, at, result, taskVars>>

\* The context of the call ends. After the select nobody looks.
TimeOut(s) ==
  /\ s \notin late
  /\ late' = IF spc[s] \in {"new", "closed", "waiting"} THEN late \cup {s} ELSE late
  /\ UNCHANGED <<callerVars, schedVars, workerVars, drainVars, spc, at, result, taskVars>>

\* The select sees the end of the context, and d.cancel ends Drain.Ctx.
Cancel(s) ==
  /\ spc[s] = "waiting" /\ s \in late
  /\ canceled' = TRUE /\ forced' = TRUE
  /\ SGoto(s, "stopping")
  /\ UNCHANGED <<callerVars, schedVars, workerVars, cut, idleCloses, late, at, result, taskVars>>

\* w.stop, for one worker after the other.
Stop(w) == \E s \in Shutdowns :
  /\ spc[s] = "stopping" /\ at[s] = w
  /\ hit' = IF w \in registered THEN hit \cup {held[w]} ELSE hit
  /\ at' = [at EXCEPT ![s] = w + 1]
  /\ SGoto(s, IF w = Workers THEN "stopped" ELSE "stopping")
  /\ UNCHANGED <<callerVars, schedVars, wpc, held, registered, live, drainVars, late, result, taskVars>>

\* Await returns after idle is closed. Its deferred cancel comes after all work.
Return(s, failed) ==
  /\ spc[s] \in {"waiting", "stopped"}
  /\ idleCloses > 0 \/ (Mistake = "no wait" /\ spc[s] = "stopped")
  /\ failed = cut
  /\ result' = [result EXCEPT ![s] = IF cut THEN "error" ELSE "nil"]
  /\ canceled' = TRUE
  /\ SGoto(s, "done")
  /\ UNCHANGED <<callerVars, schedVars, workerVars, forced, cut, idleCloses, late, at, taskVars>>

-----------------------------------------------------------------------------
Outcomes == {"ok", "failed", "goexit", "stopped"}
Answers  == {"closed", "in", "full", "waiting"}
Gets     == Tasks \cup {"sleep", "end"}
Whos     == Tasks \cup {"nobody"}

CallerStep(t) ==
  \/ \E ok \in BOOLEAN : CheckCaller(t, ok)
  \/ \E how \in Answers, calls \in BOOLEAN : Submit(t, how, calls)
  \/ GiveUp(t) \/ Answer(t)
WorkerNext(w) == \E got \in Gets, who \in Whos, calls \in BOOLEAN : Next1(w, got, who, calls)
WorkerStep(w) ==
  \/ WorkerNext(w)
  \/ \E b \in BOOLEAN : CheckTask(w, b) \/ CheckDrain(w, b) \/ CheckAgain(w, b) \/ Settle(w, b)
  \/ Gone(w) \/ Register(w) \/ Unregister(w)
  \/ \E how \in Outcomes : FunctionEnds(w, how)
ShutdownStep(s) ==
  \/ Await(s) \/ Cancel(s)
  \/ \E failed \in BOOLEAN : Return(s, failed)

Next ==
  \/ \E t \in Tasks : CallerStep(t) \/ EndContext(t)
  \/ \E w \in Ids : WorkerStep(w) \/ Stop(w)
  \/ \E s \in Shutdowns : Close(s) \/ TimeOut(s) \/ ShutdownStep(s)

\* Everything goes on, but nobody has to call Shutdown or to end a context.
Fairness ==
  /\ \A t \in Tasks : WF_vars(CallerStep(t))
  /\ \A w \in Ids : WF_vars(WorkerStep(w)) /\ WF_vars(Stop(w))
  /\ \A s \in Shutdowns : WF_vars(ShutdownStep(s))
Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
TypeOK ==
  /\ pc \in [Tasks -> {"new", "open", "waiting", "in", "refused", "out"}]
  /\ wpc \in [Ids -> {"asleep", "took", "checked", "ready", "registered", "running", "returned",
                      "settling", "settled", "dead", "end", "gone"}]
  /\ spc \in [Shutdowns -> {"new", "closed", "waiting", "stopping", "stopped", "done"}]
  /\ held \in [Ids -> Tasks \cup {NoTask}]
  /\ live \in 0..Workers
  /\ idle >= 0 /\ coming >= 0 /\ idle + coming = Free
  /\ closed => callers = <<>>

Running == {w \in Ids : wpc[w] = "running"}
InHand  == {held[w] : w \in Ids} \ {NoTask}

\* A task runs at most once, and gets one result. A task that did not run, says so.
OneEnding ==
  \A t \in Tasks :
    /\ started[t] <= 1 /\ finished[t] <= 1
    /\ outcome[t] \in {"refused", "dropped"} => started[t] = 0
LimitKept == Cardinality(Running) <= Workers
QueueKept == Waiting(ready, behind, Free) <= Queue
IdleOnce  == idleCloses <= 1

\* A task starts only after those of its key that came into the queue before it have
\* ended. So at most one of them runs.
KeyOrder == \A t \in InHand : \A u \in ahead[t] : finished[u] = 1

\* No accepted task is lost: a worker has it, or a list has it, or it has its result.
NothingLost ==
  \A t \in Tasks : pc[t] = "in" => finished[t] = 1 \/ t \in InHand \cup SetOf(ready) \cup SetOf(behind)

\* If a task is ready and a worker sleeps, a worker is on its way.
NoIdleWorker == ready # <<>> /\ idle > 0 => coming > 0

\* A task waits for its key only while an earlier one of it is ready or in a worker.
BusyKey == \A t \in SetOf(behind) : Busy(t, Active)

\* No caller waits while there is room for its task.
NoIdlePlace == \A t \in SetOf(callers) : ~Fits(t, ready, behind, Free, Active)

\* A caller goes before an earlier one only if that one waits for a busy key, and has
\* no place to wait in.
CallersInOrder ==
  [][\A i \in DOMAIN callers : pc'[callers[i]] = "in" =>
       \A j \in 1..(i - 1) :
         Busy(callers[j], SetOf(ready') \cup {held'[w] : w \in Ids}) /\ Same(callers[j]) # Same(callers[i])]_vars

\* A worker that admits a caller does not sleep before it wakes this caller.
AnswerFirst ==
  [][\A w \in Ids : wpc[w] = "settled" /\ wpc'[w] \in {"asleep", "end"} =>
       \A t \in Tasks : pc[t] = "waiting" => pc'[t] # "in"]_vars

Returned(s) == spc[s] = "done"

\* When Shutdown returns, nothing runs, and each accepted task has its result.
NothingLeft ==
  (\E s \in Shutdowns : Returned(s)) =>
    /\ \A w \in Ids : wpc[w] = "gone"
    /\ ready = <<>> /\ behind = <<>>
    /\ \A t \in Tasks : pc[t] = "in" => finished[t] = 1

\* nil means that no task was dropped, and none stopped because of the cancel.
NilIsTrue ==
  \A s \in Shutdowns : result[s] = "nil" => \A t \in Tasks : outcome[t] \notin {"dropped", "stopped"}

\* An error means that a Shutdown canceled, and that a task was dropped or failed.
ErrorIsTrue ==
  \A s \in Shutdowns : result[s] = "error" =>
    forced /\ \E t \in Tasks : outcome[t] \in {"dropped", "stopped", "failed", "goexit"}

\* After Shutdown has canceled all the contexts, each running function is canceled.
CancelReaches ==
  (\E s \in Shutdowns : spc[s] = "stopped") => \A w \in Running : PoolCanceled(held[w])

-----------------------------------------------------------------------------
\* A task that never ends by itself needs a Shutdown whose context ends.
Ends == Stuck = {} \/ \E s \in late : spc[s] # "new"
ShutdownEnds == \A s \in Shutdowns : (spc[s] # "new" /\ Ends) ~> Returned(s)
TasksEnd     == \A t \in Tasks : (pc[t] # "new" /\ Ends) ~> finished[t] = 1

\* Some tasks never end, but one worker is left. Then each task of another key ends,
\* also if those of the busy keys wait in all the places.
OthersEnd ==
  Cardinality(Stuck) < Workers =>
    \A t \in Tasks : (pc[t] # "new" /\ Same(t) \cap Stuck = {}) ~> finished[t] = 1
=============================================================================
