-------------------------------- MODULE Pool --------------------------------
\* pool.Pool in pool/pool.go, with Drain, Gate and Keep in internal/core/worker.go.
\*
\* Every state was checked with everystate 0.4.10 at these sizes. "ends" is with
\* ShutdownEnds and TasksEnd, the others only with the invariants.
\*
\*   tasks (Try, Cancelable, Stuck)  workers  queue  Shutdowns  distinct states
\*   2 (1, 1, 0)                     1        1      2             201,622  ends, Pool.cfg
\*   2 (1, 2, 1)                     3        1      1             607,486  ends
\*   3 (1, 2, 0)                     1        1      1             938,226  ends
\*   3 (1, 1, 1)                     2        1      1           1,500,634  ends
\*   3 (1, 1, 1)                     1        0      2           2,354,457  ends
\*   4 (1, 1, 1)                     1        2      1           5,353,319
\*   4 (1, 1, 0)                     2        1      1          38,990,885  LargePoolTasks.cfg
\*   4 (1, 1, 0)                     1        0      2          44,201,202
\*   3 (1, 2, 1)                     2        1      2          52,386,656  LargePool.cfg
\*
\* Above that, -simulate with -depth 300 checked random runs: 30,000 for each of
\* the seeds 1 to 6, for each of these sizes (121,874,160 states, not distinct):
\*
\*   8 (2, 4, 2)                     3        2      3
\*   8 (2, 4, 0)                     2        0      3
\*   8 (1, 8, 1)                     4        4      2
EXTENDS Naturals, Integers, Sequences, FiniteSets

CONSTANTS
  Tasks,      \* each task is one call of Go or TryGo
  Try,        \* the tasks that come through TryGo
  Cancelable, \* the tasks whose context can end
  Stuck,      \* the tasks whose function ends only after a cancel
  Workers,    \* the number of workers
  Queue,      \* the room in the queue
  Shutdowns,  \* each one is a call of Shutdown
  Mistake     \* "none", or the mistake of a Broken*.cfg

VARIABLES
  \* the caller of each task, in submit
  pc,         \* where the caller is
  ended,      \* the tasks whose context has ended
  \* the pool
  queue, closing, users, queueCloses,
  \* the workers
  wpc,        \* where the worker is
  held,       \* the task of the worker, or NoTask
  registered, \* the workers whose cancel function Shutdown can reach
  hit,        \* the tasks whose own cancel function was called
  live,
  \* the drain
  canceled,   \* Drain.Ctx has ended
  forced,     \* a Shutdown ended it, because it could not wait
  cut, idleCloses,
  \* the calls of Shutdown
  once,       \* the sync.OnceFunc in Pool.close
  spc,        \* where the call is
  late,       \* the calls whose context has ended
  at,         \* the next worker that the call stops
  result,
  \* what happened, for the properties
  started, finished, \* how often the function started, and the task got a result
  outcome

callerVars   == <<pc, ended>>
poolVars     == <<queue, closing, users, queueCloses>>
workerVars   == <<wpc, held, registered, hit, live>>
drainVars    == <<canceled, forced, cut, idleCloses>>
shutdownVars == <<once, spc, late, at, result>>
taskVars     == <<started, finished, outcome>>
vars == <<callerVars, poolVars, workerVars, drainVars, shutdownVars, taskVars>>

NoTask == "no task"
Spares == IF Mistake = "spare" THEN 1 ELSE 0
Ids    == 1..(Workers + Spares)

Init ==
  /\ pc = [t \in Tasks |-> "new"] /\ ended = {}
  /\ queue = <<>> /\ closing = FALSE /\ users = 1 /\ queueCloses = 0
  /\ wpc = [w \in Ids |-> IF w <= Workers THEN "idle" ELSE "off"]
  /\ held = [w \in Ids |-> NoTask]
  /\ registered = {} /\ hit = {} /\ live = Workers
  /\ canceled = FALSE /\ forced = FALSE /\ cut = FALSE /\ idleCloses = 0
  /\ once = "open" /\ spc = [s \in Shutdowns |-> "new"] /\ late = {}
  /\ at = [s \in Shutdowns |-> 1] /\ result = [s \in Shutdowns |-> "none"]
  /\ started = [t \in Tasks |-> 0] /\ finished = [t \in Tasks |-> 0]
  /\ outcome = [t \in Tasks |-> "none"]

Goto(t, where) == pc' = [pc EXCEPT ![t] = where] /\ UNCHANGED ended
WGoto(w, where) == wpc' = [wpc EXCEPT ![w] = where]
Finish(t, how) ==
  /\ finished' = [finished EXCEPT ![t] = @ + 1]
  /\ outcome' = [outcome EXCEPT ![t] = how]
  /\ UNCHANGED started

-----------------------------------------------------------------------------
\* submit, in the goroutine of the caller

\* The first look at ctx.Err().
CheckCaller(t, ok) ==
  /\ pc[t] = "new" /\ ok = (t \notin ended)
  /\ IF ok THEN Goto(t, "checked") /\ UNCHANGED taskVars
           ELSE Goto(t, "out") /\ Finish(t, "refused")
  /\ UNCHANGED <<poolVars, workerVars, drainVars, shutdownVars>>

\* The look at closing.
CheckClosing(t, ok) ==
  /\ pc[t] = "checked" /\ ok = ~closing
  /\ IF ok THEN Goto(t, "open") /\ UNCHANGED taskVars
           ELSE Goto(t, "out") /\ Finish(t, "refused")
  /\ UNCHANGED <<poolVars, workerVars, drainVars, shutdownVars>>

\* Gate.Enter.
Enter(t) ==
  /\ pc[t] = "open" /\ (users > 0 \/ Mistake = "gate")
  /\ users' = IF Mistake = "gate" THEN users ELSE users + 1
  /\ Goto(t, "in")
  /\ UNCHANGED <<queue, closing, queueCloses, workerVars, drainVars, shutdownVars, taskVars>>

Refuse(t) ==
  /\ pc[t] = "open" /\ users = 0 /\ Mistake # "gate"
  /\ Goto(t, "out") /\ Finish(t, "refused")
  /\ UNCHANGED <<poolVars, workerVars, drainVars, shutdownVars>>

\* Without a buffer, a task needs a worker that waits for it. The task is then
\* in queue for a moment, but this worker cannot end before it takes the task.
Room ==
  IF Queue > 0 THEN Len(queue) < Queue
  ELSE Len(queue) < Cardinality({w \in Ids : wpc[w] = "idle"})

\* The first select, when there is room.
Send(t) ==
  /\ pc[t] = "in" /\ Room
  /\ queue' = Append(queue, t)
  /\ Goto(t, "leaving")
  /\ UNCHANGED <<closing, users, queueCloses, workerVars, drainVars, shutdownVars, taskVars>>

\* The first select, when there is no room. A worker that has just started does
\* not wait for a task yet. So without a buffer this is always possible.
Full(t) ==
  /\ pc[t] = "in" /\ (Queue = 0 \/ ~Room)
  /\ IF t \in Try THEN Goto(t, "leaving") /\ Finish(t, "refused")
                  ELSE Goto(t, "waiting") /\ UNCHANGED taskVars
  /\ UNCHANGED <<poolVars, workerVars, drainVars, shutdownVars>>

\* The second select, when a worker makes room.
SendLater(t) ==
  /\ pc[t] = "waiting" /\ Room
  /\ queue' = Append(queue, t)
  /\ Goto(t, IF Mistake = "look again" THEN "sent" ELSE "leaving")
  /\ UNCHANGED <<closing, users, queueCloses, workerVars, drainVars, shutdownVars, taskVars>>

\* The mistake: a caller that has sent its task looks at closing again.
LookAgain(t) ==
  /\ pc[t] = "sent"
  /\ Goto(t, "leaving")
  /\ IF closing THEN Finish(t, "refused") ELSE UNCHANGED taskVars
  /\ UNCHANGED <<poolVars, workerVars, drainVars, shutdownVars>>

\* The second select, when ctx or the pool ends.
GiveUp(t) ==
  /\ pc[t] = "waiting" /\ (t \in ended \/ closing)
  /\ Goto(t, "leaving") /\ Finish(t, "refused")
  /\ UNCHANGED <<poolVars, workerVars, drainVars, shutdownVars>>

\* Gate.Leave, of a caller or of the first Shutdown.
CallerLeaves(t) ==
  /\ pc[t] = "leaving"
  /\ users' = IF Mistake = "gate" THEN users ELSE users - 1
  /\ Goto(t, IF users = 1 /\ Mistake # "gate" THEN "closer" ELSE "out")
  /\ UNCHANGED once
OwnerLeaves ==
  /\ once = "leaving"
  /\ users' = users - 1
  /\ once' = IF users = 1 \/ Mistake = "close twice" THEN "closer" ELSE "done"
  /\ UNCHANGED callerVars
Leave ==
  /\ OwnerLeaves \/ \E t \in Tasks : CallerLeaves(t)
  /\ UNCHANGED <<queue, closing, queueCloses, workerVars, drainVars, spc, late, at, result, taskVars>>

\* close(p.queue), by the one to whom Gate.Leave returned true.
CloseQueue ==
  /\ queueCloses' = queueCloses + 1
  /\ \/ once = "closer" /\ once' = "done" /\ UNCHANGED callerVars
     \/ \E t \in Tasks : pc[t] = "closer" /\ Goto(t, "out") /\ UNCHANGED once
  /\ UNCHANGED <<queue, closing, users, workerVars, drainVars, spc, late, at, result, taskVars>>

\* The owner of the context ends it. After the task has ended, nobody looks, and
\* the model does not keep it.
EndContext(t) ==
  /\ t \in Cancelable \ ended
  /\ ended' = IF finished[t] = 0 THEN ended \cup {t} ELSE ended
  /\ UNCHANGED <<pc, poolVars, workerVars, drainVars, shutdownVars, taskVars>>

-----------------------------------------------------------------------------
\* A worker: Work, run and settle

\* The range over the queue.
Receive(w) ==
  /\ wpc[w] = "idle" /\ queue # <<>>
  /\ held' = [held EXCEPT ![w] = Head(queue)]
  /\ queue' = Tail(queue)
  /\ WGoto(w, "took")
  /\ UNCHANGED <<callerVars, closing, users, queueCloses, registered, hit, live, drainVars, shutdownVars, taskVars>>

\* The range over the queue is at its end. Ended closes Idle if this is the last worker.
Gone(w) ==
  /\ wpc[w] = "idle" /\ queue = <<>> /\ queueCloses > 0
  /\ WGoto(w, "gone")
  /\ live' = live - 1
  /\ idleCloses' = IF live = 1 \/ Mistake = "idle" THEN idleCloses + 1 ELSE idleCloses
  /\ UNCHANGED <<callerVars, poolVars, held, registered, hit, canceled, forced, cut, shutdownVars, taskVars>>

Drop(w, how) == WGoto(w, "idle") /\ held' = [held EXCEPT ![w] = NoTask] /\ Finish(held[w], how)

\* The look at t.ctx.Err().
CheckTask(w, ok) ==
  /\ wpc[w] = "took" /\ ok = (held[w] \notin ended)
  /\ IF ok THEN WGoto(w, "checked") /\ UNCHANGED <<held, taskVars>> ELSE Drop(w, "refused")
  /\ UNCHANGED <<callerVars, poolVars, registered, hit, live, drainVars, shutdownVars>>

\* The look at Drain.Ctx. A task whose context cannot end starts at once.
CheckDrain(w, ok) ==
  /\ wpc[w] = "checked" /\ ok = ~canceled
  /\ IF ok
     THEN /\ WGoto(w, IF held[w] \in Cancelable THEN "ready" ELSE "running")
          /\ started' = [started EXCEPT ![held[w]] = @ + 1]
          /\ UNCHANGED <<held, finished, outcome, cut>>
     ELSE /\ Drop(w, "dropped")
          /\ cut' = (cut \/ Mistake # "forget")
  /\ UNCHANGED <<callerVars, poolVars, registered, hit, live, canceled, forced, idleCloses, shutdownVars>>

\* w.set(cancel).
Register(w) ==
  /\ wpc[w] = "ready"
  /\ registered' = registered \cup {w}
  /\ WGoto(w, "registered")
  /\ UNCHANGED <<callerVars, poolVars, held, hit, live, drainVars, shutdownVars, taskVars>>

\* The second look at Drain.Ctx: Shutdown may have missed the new cancel.
CheckAgain(w, ok) ==
  /\ wpc[w] = "registered" /\ ok = ~canceled
  /\ hit' = IF ok \/ Mistake = "no second look" THEN hit ELSE hit \cup {held[w]}
  /\ WGoto(w, "running")
  /\ UNCHANGED <<callerVars, poolVars, held, registered, live, drainVars, shutdownVars, taskVars>>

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
  /\ UNCHANGED <<callerVars, poolVars, held, registered, hit, live, drainVars, shutdownVars, started, finished>>

\* w.set(nil), deferred.
Unregister(w) ==
  /\ wpc[w] = "returned"
  /\ registered' = registered \ {w}
  /\ WGoto(w, "settling")
  /\ UNCHANGED <<callerVars, poolVars, held, hit, live, drainVars, shutdownVars, taskVars>>

\* settle: NoteCut, and then the result becomes visible. After a Goexit, Keep
\* starts a new goroutine for the worker. Both take some time to come back to the
\* queue, so this is one step for both.
Settle(w, failed) ==
  LET t == held[w] IN
  /\ wpc[w] = "settling" /\ failed = (outcome[t] # "ok")
  /\ cut' = (cut \/ (canceled /\ (failed \/ Mistake = "note all")))
  /\ Finish(t, outcome[t])
  /\ held' = [held EXCEPT ![w] = NoTask]
  /\ wpc' = [v \in Ids |->
       IF v = w THEN IF outcome[t] = "goexit" /\ Mistake = "no new worker" THEN "dead" ELSE "idle"
       ELSE IF outcome[t] = "goexit" /\ wpc[v] = "off" THEN "idle" ELSE wpc[v]]
  /\ UNCHANGED <<callerVars, poolVars, registered, hit, live, canceled, forced, idleCloses, shutdownVars>>

-----------------------------------------------------------------------------
\* Shutdown and Drain.Await

SGoto(s, where) == spc' = [spc EXCEPT ![s] = where]

\* close(p.closing), by the first call. The others wait in the OnceFunc.
Close(s) ==
  /\ spc[s] = "new" /\ (once = "open" \/ (Mistake = "close twice" /\ once = "done"))
  /\ closing' = TRUE
  /\ once' = "leaving"
  /\ SGoto(s, "closing")
  /\ UNCHANGED <<callerVars, queue, users, queueCloses, workerVars, drainVars, late, at, result, taskVars>>

\* The OnceFunc returns.
Await(s) ==
  /\ once = "done" /\ (spc[s] = "closing" \/ (spc[s] = "new" /\ Mistake # "close twice"))
  /\ SGoto(s, "waiting")
  /\ UNCHANGED <<callerVars, poolVars, workerVars, drainVars, once, late, at, result, taskVars>>

\* The context of the call ends. After the select nobody looks.
TimeOut(s) ==
  /\ s \notin late
  /\ late' = IF spc[s] \in {"new", "closing", "waiting"} THEN late \cup {s} ELSE late
  /\ UNCHANGED <<callerVars, poolVars, workerVars, drainVars, once, spc, at, result, taskVars>>

\* The select sees the end of the context, and d.cancel ends Drain.Ctx.
Cancel(s) ==
  /\ spc[s] = "waiting" /\ s \in late
  /\ canceled' = TRUE /\ forced' = TRUE
  /\ SGoto(s, "stopping")
  /\ UNCHANGED <<callerVars, poolVars, workerVars, cut, idleCloses, once, late, at, result, taskVars>>

\* w.stop, for one worker after the other.
Stop(w) == \E s \in Shutdowns :
  /\ spc[s] = "stopping" /\ at[s] = w
  /\ hit' = IF w \in registered THEN hit \cup {held[w]} ELSE hit
  /\ at' = [at EXCEPT ![s] = w + 1]
  /\ SGoto(s, IF w = Workers THEN "stopped" ELSE "stopping")
  /\ UNCHANGED <<callerVars, poolVars, wpc, held, registered, live, drainVars, once, late, result, taskVars>>

\* Await returns after Idle is closed. Its deferred cancel comes after all work.
Return(s, failed) ==
  /\ spc[s] \in {"waiting", "stopped"}
  /\ idleCloses > 0 \/ (Mistake = "no wait" /\ spc[s] = "stopped")
  /\ failed = cut
  /\ result' = [result EXCEPT ![s] = IF cut THEN "error" ELSE "nil"]
  /\ canceled' = TRUE
  /\ SGoto(s, "done")
  /\ UNCHANGED <<callerVars, poolVars, workerVars, forced, cut, idleCloses, once, late, at, taskVars>>

-----------------------------------------------------------------------------
Outcomes == {"ok", "failed", "goexit", "stopped"}

CallerStep(t) ==
  \/ \E ok \in BOOLEAN : CheckCaller(t, ok) \/ CheckClosing(t, ok)
  \/ Enter(t) \/ Refuse(t) \/ Send(t) \/ Full(t) \/ SendLater(t) \/ LookAgain(t) \/ GiveUp(t)
WorkerStep(w) ==
  \/ \E b \in BOOLEAN : CheckTask(w, b) \/ CheckDrain(w, b) \/ CheckAgain(w, b) \/ Settle(w, b)
  \/ Receive(w) \/ Gone(w) \/ Register(w) \/ Unregister(w)
  \/ \E how \in Outcomes : FunctionEnds(w, how)
ShutdownStep(s) ==
  \/ Await(s) \/ Cancel(s)
  \/ \E failed \in BOOLEAN : Return(s, failed)

Next ==
  \/ \E t \in Tasks : CallerStep(t) \/ EndContext(t)
  \/ \E w \in Ids : WorkerStep(w) \/ Stop(w)
  \/ \E s \in Shutdowns : Close(s) \/ TimeOut(s) \/ ShutdownStep(s)
  \/ Leave \/ CloseQueue

\* Everything goes on, but nobody has to call Shutdown or to end a context.
Fairness ==
  /\ \A t \in Tasks : WF_vars(CallerStep(t))
  /\ \A w \in Ids : WF_vars(WorkerStep(w)) /\ WF_vars(Stop(w))
  /\ \A s \in Shutdowns : WF_vars(ShutdownStep(s))
  /\ WF_vars(Leave) /\ WF_vars(CloseQueue)
Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
TypeOK ==
  /\ pc \in [Tasks -> {"new", "checked", "open", "in", "waiting", "sent", "leaving", "closer", "out"}]
  /\ wpc \in [Ids -> {"off", "idle", "took", "checked", "ready", "registered", "running", "returned",
                      "settling", "dead", "gone"}]
  /\ spc \in [Shutdowns -> {"new", "closing", "waiting", "stopping", "stopped", "done"}]
  /\ once \in {"open", "leaving", "closer", "done"}
  /\ held \in [Ids -> Tasks \cup {NoTask}]
  /\ Len(queue) <= IF Queue > 0 THEN Queue ELSE Workers
  /\ live \in 0..Workers

Running == {w \in Ids : wpc[w] = "running"}

\* A task runs at most once, and gets one result. A task that did not run, says so.
OneEnding ==
  \A t \in Tasks :
    /\ started[t] <= 1 /\ finished[t] <= 1
    /\ outcome[t] \in {"refused", "dropped"} => started[t] = 0
LimitKept      == Cardinality(Running) <= Workers
NoSendOnClosed == queueCloses > 0 => \A t \in Tasks : pc[t] \notin {"in", "waiting"}
ClosedOnce     == queueCloses <= 1
IdleOnce       == idleCloses <= 1

Returned(s) == spc[s] = "done"

\* When Shutdown returns, nothing runs, and each accepted task has its result.
NothingLeft ==
  (\E s \in Shutdowns : Returned(s)) =>
    /\ \A w \in Ids : wpc[w] \in {"off", "gone"}
    /\ queue = <<>>
    /\ \A t \in Tasks : started[t] = 1 => finished[t] = 1

\* nil means that no task was dropped, and none stopped because of the cancel.
NilIsTrue ==
  \A s \in Shutdowns : result[s] = "nil" => \A t \in Tasks : outcome[t] \notin {"dropped", "stopped"}

\* An error means that a Shutdown canceled, and that a task was dropped or failed.
ErrorIsTrue ==
  \A s \in Shutdowns : result[s] = "error" =>
    forced /\ \E t \in Tasks : outcome[t] \in {"dropped", "stopped", "failed", "goexit"}

\* After Shutdown has called all the cancel functions, each running function is canceled.
CancelReaches ==
  (\E s \in Shutdowns : spc[s] = "stopped") => \A w \in Running : PoolCanceled(held[w])

-----------------------------------------------------------------------------
\* A task that never ends by itself needs a Shutdown whose context ends.
Ends == Stuck = {} \/ \E s \in late : spc[s] # "new"
ShutdownEnds == \A s \in Shutdowns : (spc[s] # "new" /\ Ends) ~> Returned(s)
TasksEnd     == \A t \in Tasks : (pc[t] # "new" /\ Ends) ~> finished[t] = 1
=============================================================================
