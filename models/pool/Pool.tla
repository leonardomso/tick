-------------------------------- MODULE Pool --------------------------------
\* pool.Pool in pool/pool.go and its scheduler in pool/scheduler.go, with Drain and
\* Keep in internal/core/worker.go.
\*
\* Every state was checked with everystate 0.4.10 at these sizes. "ends" is with
\* TasksEnd, CanceledEnd, OthersEnd and, if there is a Shutdown, ShutdownEnds. The others are with
\* the invariants, CallersInOrder and AnswerFirst.
\*
\*   tasks (Try, Cancelable, Stuck)  keys  workers  queue  Shutdowns  distinct states
\*   2 (1, 1, 0)                     2     1        1      2             121,054  ends, Pool.cfg
\*   4 (0, 0, 1)                     2     2        1      0              69,127  ends, PoolKeys.cfg
\*   4 (0, 0, 0)                     2+2   2        0      0             163,400  ends, PoolTwoKeys.cfg
\*   2 (0, 1, 1)                     2     2        1      1              11,070  ends, PoolStop.cfg
\*   4 (0, 2, 1)                     3     1        1      0             180,340  ends, PoolCancel.cfg
\*   2 (0, 1, 1)                     0     1        1      1+1            31,529  ends, PoolDrain.cfg
\*   3 (1, 1, 0)                     2     2        1      1             723,146  ends, LargePool.cfg
\*   3 (0, 2, 1)                     2     1        1      1+1         1,486,687  ends, LargePoolDrain.cfg
\*   5 (0, 1, 1)                     2+2   2        1      0           3,548,591  ends, LargePoolCallers.cfg
\*   4 (1, 1, 0)                     3     2        1      1          15,802,584  LargePoolKeys.cfg
\*   3 (0, 2, 1)                     2     2        1      2          19,807,634  LargePoolStop.cfg
\*
\* "2+2" is two keys with two tasks each. "1+1" is one Shutdown and one Drain.
EXTENDS Naturals, Integers, Sequences, FiniteSets

CONSTANTS
  Tasks,      \* each task is one call of Go, GoKey, TryGo or TryGoKey
  Keys,       \* each key is the set of its tasks; a task without a key is in none
  Try,        \* the tasks that come through TryGo or TryGoKey
  Cancelable, \* the tasks whose context can end
  Stuck,      \* the tasks whose function ends only after a cancel
  Workers,    \* the number of workers
  Queue,      \* the places in the queue
  Shutdowns,  \* each one is a call of Shutdown or Drain
  Drains,     \* those of them that are calls of Drain
  Mistake     \* "none", or the mistake of a Broken*.cfg

VARIABLES
  \* the caller of each task
  pc,         \* where the caller is
  ended,      \* the tasks whose context has ended
  waited,     \* the tasks that leave the queue when their context ends
  \* the scheduler, under its lock
  ready, behind, callers, closed,
  idle,       \* the workers that sleep, without a call
  coming,     \* the workers that were called, and have not looked at ready yet
  leaving,    \* the workers that a sweep woke, so that they end
  resting,    \* the workers without a goroutine
  \* the workers
  wpc,        \* where the worker is. "asleep" is each one without a task
  held,       \* the task of the worker, or NoTask
  registered, \* the workers with a context that Shutdown can reach
  hit,        \* the tasks whose own context the pool canceled
  live,       \* Drain.live: the goroutines, the pool until the first Shutdown, and each drop
  ending,     \* the goroutines that are still in live, but have no worker any more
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

counts       == <<idle, coming, leaving, resting>>
callerVars   == <<pc, ended, waited>>
schedVars    == <<ready, behind, callers, closed, counts, ahead>>
runVars      == <<registered, hit>>
lives        == <<live, ending>>
workerVars   == <<wpc, held, runVars, lives>>
drainVars    == <<canceled, forced, cut, idleCloses>>
shutdownVars == <<spc, late, at, result>>
taskVars     == <<started, finished, outcome>>
vars == <<callerVars, schedVars, workerVars, drainVars, shutdownVars, taskVars>>

NoTask == "no task"
Spares == IF Mistake = "spare" THEN 1 ELSE 0
Ids    == 1..(Workers + Spares)

\* All workers rest at first. A worker is asleep if it has no goroutine, if it waits for
\* the condition, and if it is on its way. The four counts say how many of them there are
\* of each kind, and the model lets any of them be the next one.
Init ==
  /\ pc = [t \in Tasks |-> "new"] /\ ended = {} /\ waited = {}
  /\ ready = <<>> /\ behind = <<>> /\ callers = <<>> /\ closed = FALSE
  /\ idle = 0 /\ coming = 0 /\ leaving = 0 /\ resting = Workers + Spares
  /\ ahead = [t \in Tasks |-> {}]
  /\ wpc = [w \in Ids |-> "asleep"] /\ held = [w \in Ids |-> NoTask]
  /\ registered = {} /\ hit = {} /\ live = 1 /\ ending = 0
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

\* dropAtCancel. A task that must wait leaves the queue when its context ends. For another
\* one a free worker is there, which sees the end of the context. r is ready before t.
NoteWaits(t, r, free, active) ==
  waited' = IF t \in Cancelable /\ (IsBehind(t, active) \/ Len(r) >= free) THEN waited \cup {t} ELSE waited

NoteAhead(t, b, active) == ahead' = [ahead EXCEPT ![t] = (Same(t) \cap (active \cup SetOf(b))) \ {t}]

\* call, with r after the change, and c as coming. Only the code knows if the last task
\* was tiny, so a second worker can be called or not. The first one must be called. One
\* that sleeps goes before one that rests, which needs a new goroutine.
Call(r, c, calls) ==
  LET can == idle + resting > 0 IN
  /\ calls => can /\ c < Len(r)
  /\ (can /\ c = 0 /\ r # <<>>) => (calls \/ Mistake = "no chain")
  /\ coming'  = IF calls THEN c + 1 ELSE c
  /\ idle'    = IF calls /\ idle > 0 THEN idle - 1 ELSE idle
  /\ resting' = IF calls /\ idle = 0 THEN resting - 1 ELSE resting
  /\ live'    = IF calls /\ idle = 0 /\ Mistake # "no enter" THEN live + 1 ELSE live

-----------------------------------------------------------------------------
\* submit, in the goroutine of the caller

\* The look at ctx.Err().
CheckCaller(t, ok) ==
  /\ pc[t] = "new" /\ ok = (t \notin ended)
  /\ pc' = [pc EXCEPT ![t] = IF ok THEN "open" ELSE "out"]
  /\ IF ok THEN UNCHANGED taskVars ELSE Finish(t, "refused")
  /\ UNCHANGED <<ended, waited, schedVars, workerVars, drainVars, shutdownVars>>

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
          /\ NoteWaits(t, ready, Free, Active)
          /\ Call(ready', coming, calls)
     ELSE ~calls /\ UNCHANGED <<waited, ready, behind, idle, coming, resting, live, ahead>>
  /\ callers' = IF how = "waiting" THEN Append(callers, t) ELSE callers
  /\ UNCHANGED <<ended, closed, leaving, wpc, held, runVars, ending, drainVars, shutdownVars>>

\* The context ends before there is an answer.
GiveUp(t) ==
  /\ pc[t] = "waiting" /\ t \in ended /\ t \in SetOf(callers)
  /\ callers' = IF Mistake = "stay" THEN callers ELSE Without(callers, t)
  /\ pc' = [pc EXCEPT ![t] = "out"] /\ Finish(t, "refused")
  /\ UNCHANGED <<ended, waited, ready, behind, closed, counts, ahead, workerVars, drainVars, shutdownVars>>

\* A caller that Shutdown refused goes on.
Answer(t) ==
  /\ pc[t] = "refused"
  /\ pc' = [pc EXCEPT ![t] = "out"] /\ Finish(t, "refused")
  /\ UNCHANGED <<ended, waited, schedVars, workerVars, drainVars, shutdownVars>>

\* The owner of the context ends it. After the task has ended, nobody looks, and
\* the model does not keep it.
EndContext(t) ==
  /\ t \in Cancelable \ ended
  /\ ended' = IF finished[t] = 0 THEN ended \cup {t} ELSE ended
  /\ UNCHANGED <<pc, waited, schedVars, workerVars, drainVars, shutdownVars, taskVars>>

\* scheduler.drop, in the goroutine of context.AfterFunc. A task that had to wait leaves
\* the queue when its context ends, also if no worker ever gets free. Its place goes to
\* one caller, and the next task of its key becomes ready. The Drain waits for the result.
Drop(t, who, calls) ==
  LET inReady == t \in SetOf(ready)
      mine    == IF inReady THEN {i \in DOMAIN behind : behind[i] \in Same(t)} ELSE {}
      heir    == {behind[i] : i \in {i \in mine : \A j \in mine : i <= j}}
      r1      == IF heir = {} \/ Mistake = "drop no heir" THEN Without(ready, t)
                 ELSE Append(Without(ready, t), CHOOSE u \in heir : TRUE)
      b1      == SelectSeq(behind, LAMBDA u : u # t /\ u \notin heir)
      active1 == (Active \ {t}) \cup heir
      open    == IF callers = <<>> \/ Mistake = "drop admits nobody" THEN {}
                 ELSE IF Place(r1, b1, Free) THEN {1}
                 ELSE IF Len(r1) < Free THEN {i \in DOMAIN callers : ~Busy(callers[i], active1)}
                 ELSE {}
      first   == {i \in open : \A j \in open : i <= j}
      new     == {callers[i] : i \in first}
      c       == CHOOSE u \in new : TRUE
      r2      == IF new = {} THEN r1 ELSE AcceptR(c, r1, active1)
      b2      == IF new = {} THEN b1 ELSE AcceptB(c, b1, active1)
      entered == IF Mistake = "drop no enter" THEN live ELSE live + 1
      can     == idle + resting > 0
  IN
  /\ t \in ended \cap waited /\ t \in SetOf(ready) \cup SetOf(behind)
  /\ Mistake # "no drop"
  /\ who = IF new = {} THEN "nobody" ELSE c
  /\ callers' = IF new = {} THEN callers ELSE Without(callers, c)
  /\ pc' = [u \in Tasks |-> IF u = t THEN "dropping" ELSE IF u \in new THEN "in" ELSE pc[u]]
  /\ IF new = {} THEN UNCHANGED <<ahead, waited>>
     ELSE NoteAhead(c, b1, active1) /\ NoteWaits(c, r1, Free, active1)
  /\ ready' = r2 /\ behind' = b2
  /\ calls => can /\ coming < Len(r2)
  /\ (can /\ coming = 0 /\ r2 # <<>>) => calls
  /\ coming'  = IF calls THEN coming + 1 ELSE coming
  /\ idle'    = IF calls /\ idle > 0 THEN idle - 1 ELSE idle
  /\ resting' = IF calls /\ idle = 0 THEN resting - 1 ELSE resting
  /\ live'    = IF calls /\ idle = 0 THEN entered + 1 ELSE entered
  /\ UNCHANGED <<ended, closed, leaving, wpc, held, runVars, ending, drainVars, shutdownVars, taskVars>>

\* The task that left the queue gets its result, and then its goroutine leaves the Drain.
DropEnds(t) ==
  /\ pc[t] = "dropping"
  /\ pc' = [pc EXCEPT ![t] = "in"] /\ Finish(t, "refused")
  /\ live' = live - 1
  /\ idleCloses' = IF live = 1 THEN idleCloses + 1 ELSE idleCloses
  /\ UNCHANGED <<ended, waited, schedVars, wpc, held, runVars, ending, canceled, forced, cut, shutdownVars>>

-----------------------------------------------------------------------------
\* A worker: next, run and settle

\* next. It ends the task of w, admits one caller, and takes a task. got is that task,
\* or "sleep", or "rest" if its goroutine ends. who is the caller, or "nobody". A worker
\* that leaves after a sweep still takes a task if there is one.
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
  IN \E leaves \in BOOLEAN :
  LET come    == IF back \/ leaves THEN coming ELSE coming - 1
      rests   == r2 = <<>> /\ (closed \/ leaves)
  IN
  /\ back => ~leaves
  /\ ~back => wpc[w] = "asleep" /\ (IF leaves THEN leaving > 0 ELSE coming > 0)
  /\ leaving' = IF leaves THEN leaving - 1 ELSE leaving
  /\ who = IF new = {} THEN "nobody" ELSE c
  /\ callers' = IF new = {} THEN callers ELSE Without(callers, c)
  /\ pc' = IF new = {} THEN pc ELSE [pc EXCEPT ![c] = "in"]
  /\ IF new = {} THEN UNCHANGED <<ahead, waited>>
     ELSE NoteAhead(c, b1, active1) /\ NoteWaits(c, r1, free1, active1)
  /\ behind' = b2
  /\ IF r2 = <<>> \/ (leaves /\ Mistake = "leave blind")
     THEN /\ got = IF rests \/ leaves THEN "rest" ELSE "sleep"
          /\ ~calls
          /\ WGoto(w, "asleep") /\ held' = [held EXCEPT ![w] = NoTask]
          /\ ready' = r2 /\ coming' = come /\ UNCHANGED live
          /\ IF got = "rest" THEN resting' = resting + 1 /\ ending' = ending + 1 /\ UNCHANGED idle
                            ELSE idle' = idle + 1 /\ UNCHANGED <<resting, ending>>
     ELSE /\ got = Head(r2)
          /\ WGoto(w, "took") /\ held' = [held EXCEPT ![w] = Head(r2)]
          /\ ready' = Tail(r2)
          /\ Call(Tail(r2), come, calls) /\ UNCHANGED ending
  /\ UNCHANGED <<ended, closed, runVars, drainVars, shutdownVars, taskVars>>

\* sweep. The code chooses the number n, from what the pool needed since the last sweep.
\* It is safe for each number.
Sweep(n) ==
  /\ ~closed /\ n <= idle /\ Mistake # "no sweep"
  /\ idle' = idle - n /\ leaving' = leaving + n
  /\ UNCHANGED <<callerVars, ready, behind, callers, closed, coming, resting, ahead, workerVars, drainVars, shutdownVars, taskVars>>

\* w.Ended. The last one that leaves the Drain closes Drain.idle. A new goroutine can
\* already run for the same worker.
Gone ==
  /\ ending > 0
  /\ ending' = ending - 1
  /\ live' = live - 1
  /\ idleCloses' = IF live = 1 \/ Mistake = "idle" THEN idleCloses + 1 ELSE idleCloses
  /\ UNCHANGED <<callerVars, schedVars, wpc, held, runVars, canceled, forced, cut, shutdownVars, taskVars>>

\* The look at t.ctx.Err().
CheckTask(w, ok) ==
  /\ wpc[w] = "took" /\ ok = (held[w] \notin ended)
  /\ IF ok THEN WGoto(w, "checked") /\ UNCHANGED taskVars
           ELSE WGoto(w, "settled") /\ Finish(held[w], "refused")
  /\ UNCHANGED <<callerVars, schedVars, held, runVars, lives, drainVars, shutdownVars>>

\* Drain.Start. A task whose context cannot end starts at once.
CheckDrain(w, ok) ==
  /\ wpc[w] = "checked" /\ ok = ~canceled
  /\ IF ok
     THEN /\ WGoto(w, IF held[w] \in Cancelable THEN "ready" ELSE "running")
          /\ started' = [started EXCEPT ![held[w]] = @ + 1]
          /\ UNCHANGED <<finished, outcome, cut>>
     ELSE /\ WGoto(w, "settled") /\ Finish(held[w], "dropped")
          /\ cut' = (cut \/ Mistake # "forget")
  /\ UNCHANGED <<callerVars, schedVars, held, runVars, lives, canceled, forced, idleCloses, shutdownVars>>

\* w.register.
Register(w) ==
  /\ wpc[w] = "ready"
  /\ registered' = registered \cup {w}
  /\ WGoto(w, "registered")
  /\ UNCHANGED <<callerVars, schedVars, held, hit, lives, drainVars, shutdownVars, taskVars>>

\* The second look at Drain.Ctx: Shutdown may have missed the new context.
CheckAgain(w, ok) ==
  /\ wpc[w] = "registered" /\ ok = ~canceled
  /\ hit' = IF ok \/ Mistake = "no second look" THEN hit ELSE hit \cup {held[w]}
  /\ WGoto(w, "running")
  /\ UNCHANGED <<callerVars, schedVars, held, registered, lives, drainVars, shutdownVars, taskVars>>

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
  /\ UNCHANGED <<callerVars, schedVars, held, runVars, lives, drainVars, shutdownVars, started, finished>>

\* w.unregister, deferred.
Unregister(w) ==
  /\ wpc[w] = "returned"
  /\ registered' = registered \ {w}
  /\ WGoto(w, "settling")
  /\ UNCHANGED <<callerVars, schedVars, held, hit, lives, drainVars, shutdownVars, taskVars>>

\* settle: Drain.End, and then the result becomes visible. After a Goexit, Keep starts
\* a new goroutine for the worker. It knows the task of the old one, so it is one step
\* for both.
Settle(w, failed) ==
  LET t == held[w] IN
  /\ wpc[w] = "settling" /\ failed = (outcome[t] # "ok")
  /\ cut' = (cut \/ (canceled /\ (failed \/ Mistake = "note all")))
  /\ Finish(t, outcome[t])
  /\ WGoto(w, IF outcome[t] = "goexit" /\ Mistake = "no new worker" THEN "dead" ELSE "settled")
  /\ UNCHANGED <<callerVars, schedVars, held, runVars, lives, canceled, forced, idleCloses, shutdownVars>>

-----------------------------------------------------------------------------
\* Shutdown and Drain.Await

SGoto(s, where) == spc' = [spc EXCEPT ![s] = where]

\* close. A second call finds no caller and no worker that sleeps. The first one takes the
\* pool itself out of the Drain.
Close(s) ==
  /\ spc[s] = "new"
  /\ closed' = TRUE
  /\ callers' = <<>>
  /\ pc' = [t \in Tasks |-> IF t \in SetOf(callers) THEN "refused" ELSE pc[t]]
  /\ IF Mistake = "wake nobody" THEN UNCHANGED <<idle, coming>> ELSE idle' = 0 /\ coming' = coming + idle
  /\ live' = IF closed /\ Mistake # "leave twice" THEN live ELSE live - 1
  /\ idleCloses' = IF live = 1 /\ live' = 0 THEN idleCloses + 1 ELSE idleCloses
  /\ SGoto(s, "closed")
  /\ UNCHANGED <<ended, waited, ready, behind, leaving, resting, ahead, wpc, held, runVars, ending, canceled, forced, cut, late, at, result, taskVars>>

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

\* The select of Drain.Wait sees the end of the context. The call of Pool.Drain returns,
\* and the tasks go on.
GoAway(s) ==
  /\ spc[s] = "waiting" /\ s \in late /\ s \in Drains /\ Mistake # "drain waits"
  /\ result' = [result EXCEPT ![s] = "away"]
  /\ SGoto(s, "done")
  /\ UNCHANGED <<callerVars, schedVars, workerVars, drainVars, late, at, taskVars>>

\* The select sees the end of the context, and d.cancel ends Drain.Ctx.
Cancel(s) ==
  /\ spc[s] = "waiting" /\ s \in late /\ (s \notin Drains \/ Mistake = "drain cancels")
  /\ canceled' = TRUE /\ forced' = TRUE
  /\ SGoto(s, "stopping")
  /\ UNCHANGED <<callerVars, schedVars, workerVars, cut, idleCloses, late, at, result, taskVars>>

\* w.stop, for one worker after the other.
Stop(w) == \E s \in Shutdowns :
  /\ spc[s] = "stopping" /\ at[s] = w
  /\ hit' = IF w \in registered THEN hit \cup {held[w]} ELSE hit
  /\ at' = [at EXCEPT ![s] = w + 1]
  /\ SGoto(s, IF w = Workers THEN "stopped" ELSE "stopping")
  /\ UNCHANGED <<callerVars, schedVars, wpc, held, registered, lives, drainVars, late, result, taskVars>>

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
Gets     == Tasks \cup {"sleep", "rest"}
Whos     == Tasks \cup {"nobody"}

CallerStep(t) ==
  \/ \E ok \in BOOLEAN : CheckCaller(t, ok)
  \/ \E how \in Answers, calls \in BOOLEAN : Submit(t, how, calls)
  \/ GiveUp(t) \/ Answer(t)
DropStep(t) ==
  \/ DropEnds(t)
  \/ \E who \in Whos, calls \in BOOLEAN : Drop(t, who, calls)
WorkerNext(w) == \E got \in Gets, who \in Whos, calls \in BOOLEAN : Next1(w, got, who, calls)
WorkerStep(w) ==
  \/ WorkerNext(w)
  \/ \E b \in BOOLEAN : CheckTask(w, b) \/ CheckDrain(w, b) \/ CheckAgain(w, b) \/ Settle(w, b)
  \/ Register(w) \/ Unregister(w)
  \/ \E how \in Outcomes : FunctionEnds(w, how)
ShutdownStep(s) ==
  \/ Await(s) \/ Cancel(s) \/ GoAway(s)
  \/ \E failed \in BOOLEAN : Return(s, failed)

Next ==
  \/ \E t \in Tasks : CallerStep(t) \/ EndContext(t) \/ DropStep(t)
  \/ \E w \in Ids : WorkerStep(w) \/ Stop(w)
  \/ Gone \/ \E n \in 0..Workers : Sweep(n)
  \/ \E s \in Shutdowns : Close(s) \/ TimeOut(s) \/ ShutdownStep(s)

\* Everything goes on, but nobody has to call Shutdown or to end a context.
Fairness ==
  /\ \A t \in Tasks : WF_vars(CallerStep(t)) /\ WF_vars(DropStep(t))
  /\ \A w \in Ids : WF_vars(WorkerStep(w)) /\ WF_vars(Stop(w))
  /\ \A s \in Shutdowns : WF_vars(ShutdownStep(s))
  /\ WF_vars(Gone) /\ WF_vars(idle > 0 /\ Sweep(idle))
Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
Dropping == {t \in Tasks : pc[t] = "dropping"}

TypeOK ==
  /\ pc \in [Tasks -> {"new", "open", "waiting", "in", "dropping", "refused", "out"}]
  /\ wpc \in [Ids -> {"asleep", "took", "checked", "ready", "registered", "running", "returned",
                      "settling", "settled", "dead"}]
  /\ spc \in [Shutdowns -> {"new", "closed", "waiting", "stopping", "stopped", "done"}]
  /\ held \in [Ids -> Tasks \cup {NoTask}]
  /\ idle >= 0 /\ coming >= 0 /\ leaving >= 0 /\ resting >= 0
  /\ idle + coming + leaving + resting = Free
  /\ live = Cardinality(Ids) - resting + ending + Cardinality(Dropping) + (IF closed THEN 0 ELSE 1)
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
\* ended, or left the queue. So at most one of them runs.
KeyOrder == \A t \in InHand : \A u \in ahead[t] : finished[u] = 1 \/ u \in Dropping

\* No accepted task is lost: a worker has it, or a list has it, or it has its result.
NothingLost ==
  \A t \in Tasks : pc[t] = "in" => finished[t] = 1 \/ t \in InHand \cup SetOf(ready) \cup SetOf(behind)

\* If a task is ready and a worker sleeps or rests, a worker is on its way.
NoIdleWorker == ready # <<>> /\ idle + resting > 0 => coming + leaving > 0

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
  [][\A w \in Ids : wpc[w] = "settled" /\ wpc'[w] = "asleep" =>
       \A t \in Tasks : pc[t] = "waiting" => pc'[t] # "in"]_vars

\* A call of Drain whose context ended has returned too, but nothing has ended.
Returned(s) == spc[s] = "done"
Waited(s)   == Returned(s) /\ result[s] # "away"

\* When Shutdown returns, nothing runs, and each accepted task has its result. So it is
\* when Drain returns nil.
NothingLeft ==
  (\E s \in Shutdowns : Waited(s)) =>
    /\ Dropping = {}
    /\ resting = Cardinality(Ids) /\ ending = 0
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

\* Only a call of Shutdown cancels a task. Drain does not.
DrainCancelsNothing == forced => \E s \in Shutdowns \ Drains : spc[s] \in {"stopping", "stopped", "done"}

-----------------------------------------------------------------------------
\* A task that never ends by itself needs a Shutdown whose context ends.
Ends == Stuck = {} \/ \E s \in late \ Drains : spc[s] # "new"
ShutdownEnds == \A s \in Shutdowns : (spc[s] # "new" /\ Ends) ~> Returned(s)

\* A call of Drain whose context ends returns, also if a task never ends.
DrainEnds == \A s \in Drains : (spc[s] # "new" /\ s \in late) ~> Returned(s)

\* A task whose context has ended gets its result, also if no worker ever gets free.
CanceledEnd == \A t \in Cancelable : t \in ended ~> finished[t] = 1
TasksEnd     == \A t \in Tasks : (pc[t] # "new" /\ Ends) ~> finished[t] = 1

\* Some tasks never end, but one worker is left. Then each task of another key ends,
\* also if those of the busy keys wait in all the places.
OthersEnd ==
  Cardinality(Stuck) < Workers =>
    \A t \in Tasks : (pc[t] # "new" /\ Same(t) \cap Stuck = {}) ~> finished[t] = 1

\* After all the work, no goroutine is left, also if nobody calls Shutdown.
NothingForgotten == (\A t \in Tasks : finished[t] = 1) ~> (resting = Cardinality(Ids) /\ ending = 0)
=============================================================================
