------------------------------- MODULE Batch -------------------------------
\* batch.Batcher in batch/batch.go, with Drain and Keep in internal/core/worker.go.
\*
\* Every state was checked with everystate 0.4.10 at these sizes. "ends" is with
\* ShutdownEnds and CallersEnd, the others only with the invariants.
\*
\*   callers (Impatient)  Size  Wait   Limit  Shutdowns  distinct states
\*   3 (1)                2     TRUE   1      1             581,808  ends, Batch.cfg
\*   2 (2)                2     TRUE   1      1              84,148  ends, BatchStay.cfg
\*   3 (2)                2     TRUE   1      1           2,006,670  ends, LargeBatchStay.cfg
\*   4 (0)                1     TRUE   2      1             727,838
\*   3 (1)                2     TRUE   2      1           1,431,711  ends
\*   3 (2)                2     FALSE  1      2           3,254,160  ends
\*   4 (1)                3     FALSE  2      1           6,759,045
\*   3 (3)                3     TRUE   2      1          13,343,982
\*   4 (1)                2     TRUE   1      1          13,429,586  LargeBatchCallers.cfg
\*   3 (2)                2     TRUE   2      2          38,277,642  LargeBatch.cfg
\*
\* The two with "Stay" in their name have WaitForAnswer.
\*
\* Above that, -simulate with -depth 300 checked random runs: 30,000 for each of
\* the seeds 1 to 6, for each of these sizes (40,656,487 states, not distinct):
\*
\*   8 (3)                3     TRUE   2      3
\*   8 (8)                2     TRUE   3      2
\*   8 (2)                3     FALSE  2      2
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
  Callers,   \* each one calls Do once. A batch has the name of its first caller
  Impatient, \* the callers whose context can end
  Size,      \* MaxSize
  Wait,      \* FALSE if MaxWait is 0
  Limit,
  Shutdowns, \* each one is a call of Shutdown
  Stay,      \* WaitForAnswer
  Mistake    \* "none", or the mistake of a Broken*.cfg

VARIABLES
  \* the callers
  pc,       \* where the caller is
  ended,    \* the callers whose context has ended
  in,       \* the batch of each caller
  got,      \* what Do returned: the caller whose item gave the result, or a word
  \* the fields under Batcher.mu
  closed, current, due, ready,
  running,  \* Batcher.running
  \* the timer
  timer,    \* it is set
  fired,    \* the calls of expire that have not got the lock yet
  aged,     \* the batches that have waited for MaxWait
  \* the batches
  items,    \* the callers, in the order in which they came
  left,     \* batch.canceled
  sent,     \* the items that f gets, after compact
  bpc,      \* where the batch is
  outcome,
  calls,    \* in how many calls of f each item was
  loops,    \* the goroutines that run no batch at this moment
  \* Drain and the calls of Shutdown
  canceled, forced, cut, idleCloses, spc, late, result

callerVars   == <<pc, ended, in, got>>
queueVars    == <<closed, current, due, ready>>
timerVars    == <<timer, fired, aged>>
batchVars    == <<items, left, sent, bpc, outcome, calls>>
workerVars   == <<running, loops>>
drainVars    == <<canceled, forced, cut, idleCloses>>
shutdownVars == <<spc, late, result>>
vars == <<callerVars, queueVars, timerVars, batchVars, workerVars, drainVars, shutdownVars>>

None == "none"

Init ==
  /\ pc = [c \in Callers |-> "new"] /\ ended = {}
  /\ in = [c \in Callers |-> None] /\ got = [c \in Callers |-> "nothing yet"]
  /\ closed = FALSE /\ current = None /\ due = FALSE /\ ready = <<>> /\ running = 0
  /\ timer = FALSE /\ fired = 0 /\ aged = {}
  /\ items = [b \in Callers |-> <<>>] /\ left = [b \in Callers |-> {}]
  /\ sent = [b \in Callers |-> <<>>] /\ bpc = [b \in Callers |-> "none"]
  /\ outcome = [b \in Callers |-> "none"] /\ calls = [c \in Callers |-> 0] /\ loops = 0
  /\ canceled = FALSE /\ forced = FALSE /\ cut = FALSE /\ idleCloses = 0
  /\ spc = [s \in Shutdowns |-> "new"] /\ late = {}
  /\ result = [s \in Shutdowns |-> "none"]

\* startNext, at the end of a step that has changed ready and due.
StartNext ==
  IF (running < Limit \/ Mistake = "limit") /\ (ready' # <<>> \/ due')
  THEN running' = running + 1 /\ loops' = loops + 1
  ELSE UNCHANGED workerVars

-----------------------------------------------------------------------------
\* Do, in the goroutine of the caller

\* The look at ctx.Err(), when it has ended.
Refuse(c) ==
  /\ pc[c] = "new" /\ c \in ended
  /\ pc' = [pc EXCEPT ![c] = "out"] /\ got' = [got EXCEPT ![c] = "not started"]
  /\ UNCHANGED <<ended, in, queueVars, timerVars, batchVars, workerVars, drainVars, shutdownVars>>

\* add, when the batcher is closed.
Closed(c) ==
  /\ pc[c] = "new" /\ closed
  /\ pc' = [pc EXCEPT ![c] = "out"] /\ got' = [got EXCEPT ![c] = "not started"]
  /\ UNCHANGED <<ended, in, queueVars, timerVars, batchVars, workerVars, drainVars, shutdownVars>>

\* add, with schedule, take and startNext. All of it is under the lock.
Add(c) ==
  LET new  == current = None
      b    == IF new THEN c ELSE current
      full == Len(items[b]) + 1 = Size + (IF Mistake = "size" THEN 1 ELSE 0)
  IN
  /\ pc[c] = "new" /\ ~closed
  /\ pc' = [pc EXCEPT ![c] = "waiting"] /\ in' = [in EXCEPT ![c] = b]
  /\ items' = [items EXCEPT ![b] = Append(@, c)]
  /\ bpc' = [bpc EXCEPT ![b] = IF full THEN "ready" ELSE "open"]
  /\ current' = IF full THEN None ELSE b
  /\ due' = IF full THEN FALSE ELSE IF new THEN ~Wait ELSE due
  /\ ready' = IF full THEN Append(ready, b) ELSE ready
  /\ timer' = IF full THEN FALSE ELSE IF new THEN Wait ELSE timer
  /\ StartNext
  /\ UNCHANGED <<ended, got, closed, fired, aged, left, sent, outcome, calls, drainVars, shutdownVars>>

\* The place of caller c in the results. compact has moved the items if a caller left.
Place(b, c) ==
  LET before == {i \in 1..Len(items[b]) : items[b][i] = c}
      after  == {i \in 1..Len(sent[b]) : sent[b][i] = c}
  IN CHOOSE i \in (IF Mistake = "position" THEN before ELSE after) : TRUE

\* What Do returns after the batch is done.
Answer(c) ==
  LET b == in[c] IN
  CASE outcome[b] = "ok"      -> IF Place(b, c) <= Len(sent[b]) THEN sent[b][Place(b, c)] ELSE "panic"
    [] outcome[b] = "dropped" -> "not started"
    [] OTHER                  -> "failed"

\* The select sees that the batch is done.
Receive(c) ==
  /\ pc[c] \in {"waiting", "staying"} /\ bpc[in[c]] = "done"
  /\ pc' = [pc EXCEPT ![c] = "out"] /\ got' = [got EXCEPT ![c] = Answer(c)]
  /\ UNCHANGED <<ended, in, queueVars, timerVars, batchVars, workerVars, drainVars, shutdownVars>>

\* The select sees the end of ctx.
GiveUp(c) ==
  /\ pc[c] = "waiting" /\ c \in ended
  /\ pc' = [pc EXCEPT ![c] = "leaving"]
  /\ UNCHANGED <<ended, in, got, queueVars, timerVars, batchVars, workerVars, drainVars, shutdownVars>>

\* abandon, under the lock, with remove. A full batch that nobody waits for is
\* forgotten. The current one can still get callers. With WaitForAnswer, a caller whose
\* batch has started stays until it is done.
Abandon(c) ==
  LET b == in[c]
      early == bpc[b] \in {"open", "ready"} \/ (Mistake = "abandon" /\ bpc[b] # "done")
      stays == Stay /\ ~early /\ Mistake # "leave"
      gone  == bpc[b] = "ready" /\ Mistake # "keep" /\ \A i \in 1..Len(items[b]) : items[b][i] \in left[b] \cup {c}
  IN
  /\ pc[c] = "leaving"
  /\ pc' = [pc EXCEPT ![c] = IF stays THEN "staying" ELSE "out"]
  /\ got' = [got EXCEPT ![c] = IF stays THEN @ ELSE IF early THEN "not started" ELSE IF bpc[b] = "done" THEN Answer(c) ELSE "left"]
  /\ left' = IF early THEN [left EXCEPT ![b] = @ \cup {c}] ELSE left
  /\ ready' = IF gone THEN SelectSeq(ready, LAMBDA r : r # b) ELSE ready
  /\ bpc' = IF gone THEN [bpc EXCEPT ![b] = "forgotten"] ELSE bpc
  /\ UNCHANGED <<ended, in, closed, current, due, timerVars, items, sent, outcome, calls, workerVars, drainVars, shutdownVars>>

\* The owner of the context ends it.
EndContext(c) ==
  /\ c \in Impatient \ ended /\ pc[c] \in {"new", "waiting"}
  /\ ended' = ended \cup {c}
  /\ UNCHANGED <<pc, in, got, queueVars, timerVars, batchVars, workerVars, drainVars, shutdownVars>>

-----------------------------------------------------------------------------
\* The timer

\* MaxWait has passed since the first item of the current batch.
Age ==
  /\ Wait /\ current # None /\ current \notin aged
  /\ aged' = aged \cup {current}
  /\ UNCHANGED <<callerVars, queueVars, timer, fired, batchVars, workerVars, drainVars, shutdownVars>>

\* The timer starts the goroutine of expire, which may get the lock much later.
Fire ==
  /\ timer /\ current \in aged
  /\ timer' = FALSE /\ fired' = fired + 1
  /\ UNCHANGED <<callerVars, queueVars, aged, batchVars, workerVars, drainVars, shutdownVars>>

\* expire, under the lock. The current batch may be younger than this timer.
Expire ==
  /\ fired > 0 /\ fired' = fired - 1
  /\ IF current # None /\ (current \in aged \/ Mistake = "late timer")
     THEN due' = TRUE /\ UNCHANGED ready /\ IF Mistake = "no start" THEN UNCHANGED workerVars ELSE StartNext
     ELSE UNCHANGED <<due, ready, workerVars>>
  /\ UNCHANGED <<callerVars, closed, current, timer, aged, batchVars, drainVars, shutdownVars>>

-----------------------------------------------------------------------------
\* The goroutines that run batches

Kept(b) == SelectSeq(items[b], LAMBDA c : c \notin left[b])

\* next, under the lock: a full batch, or the current one if it is due, or nothing.
\* After Close, the last goroutine that finds nothing is the last to leave the Drain.
Take ==
  /\ loops > 0 /\ loops' = loops - 1
  /\ LET b == IF ready # <<>> THEN Head(ready) ELSE IF due THEN current ELSE None IN
     IF b # None
     THEN /\ bpc' = [bpc EXCEPT ![b] = "taken"]
          /\ sent' = [sent EXCEPT ![b] = Kept(b)]
          /\ ready' = IF ready # <<>> /\ Mistake # "twice" THEN Tail(ready) ELSE ready
          /\ IF ready = <<>> THEN current' = None /\ due' = FALSE /\ timer' = FALSE
                             ELSE UNCHANGED <<current, due, timer>>
          /\ UNCHANGED <<running, idleCloses>>
     ELSE /\ running' = running - 1
          /\ idleCloses' = IF closed /\ (running = 1 \/ Mistake = "idle") THEN idleCloses + 1 ELSE idleCloses
          /\ UNCHANGED <<current, due, ready, timer, bpc, sent>>
  /\ UNCHANGED <<callerVars, closed, fired, aged, items, left, outcome, calls, canceled, forced, cut, shutdownVars>>

\* The start of run: nobody waits, or Drain.Start reports false, or f is called.
Check(b, how) ==
  /\ bpc[b] = "taken"
  /\ how = IF sent[b] = <<>> /\ Mistake # "empty" THEN "empty" ELSE IF canceled THEN "dropped" ELSE "run"
  /\ bpc' = [bpc EXCEPT ![b] = IF how = "run" THEN "running" ELSE "finished"]
  /\ outcome' = IF how = "run" THEN outcome ELSE [outcome EXCEPT ![b] = how]
  /\ calls' = [c \in Callers |->
       IF how = "run" /\ \E i \in 1..Len(sent[b]) : sent[b][i] = c THEN calls[c] + 1 ELSE calls[c]]
  /\ cut' = (cut \/ (how = "dropped" /\ Mistake # "forget"))
  /\ UNCHANGED <<callerVars, queueVars, timerVars, items, left, sent, workerVars, canceled, forced, idleCloses, shutdownVars>>

\* f returns the results, fails for a reason of its own, calls Goexit, or stops
\* because Drain.Ctx has ended.
FunctionEnds(b, how) ==
  /\ bpc[b] = "running"
  /\ how = "stopped" => canceled
  /\ bpc' = [bpc EXCEPT ![b] = "returned"]
  /\ outcome' = [outcome EXCEPT ![b] = how]
  /\ UNCHANGED <<callerVars, queueVars, timerVars, items, left, sent, calls, workerVars, drainVars, shutdownVars>>

\* The deferred function of run, with Drain.End.
Settle(b, failed) ==
  /\ bpc[b] = "returned" /\ failed = (outcome[b] # "ok")
  /\ cut' = (cut \/ (canceled /\ (failed \/ Mistake = "note all")))
  /\ bpc' = [bpc EXCEPT ![b] = "finished"]
  /\ UNCHANGED <<callerVars, queueVars, timerVars, items, left, sent, outcome, calls, workerVars, canceled, forced, idleCloses, shutdownVars>>

\* close(c.done). Then the goroutine, or the one that replaces it after a
\* Goexit, looks for the next batch.
Finish(b) ==
  /\ bpc[b] = "finished"
  /\ bpc' = [bpc EXCEPT ![b] = "done"]
  /\ loops' = IF outcome[b] = "goexit" /\ Mistake = "no new goroutine" THEN loops ELSE loops + 1
  /\ UNCHANGED <<callerVars, queueVars, timerVars, items, left, sent, outcome, calls, running, drainVars, shutdownVars>>

-----------------------------------------------------------------------------
\* Shutdown and Drain.Await

\* The first part of Shutdown, under the lock. Only the first call changes something.
Close(s) ==
  /\ spc[s] = "new" /\ spc' = [spc EXCEPT ![s] = "waiting"]
  /\ closed' = TRUE
  /\ IF closed
     THEN UNCHANGED <<current, due, ready, timer, bpc, workerVars, idleCloses>>
     ELSE /\ IF current # None
             THEN /\ ready' = Append(ready, current) /\ bpc' = [bpc EXCEPT ![current] = "ready"]
                  /\ current' = None /\ due' = FALSE /\ timer' = FALSE
                  /\ StartNext
             ELSE UNCHANGED <<current, due, ready, timer, bpc, workerVars>>
          /\ idleCloses' = IF running' = 0 THEN idleCloses + 1 ELSE idleCloses
  /\ UNCHANGED <<callerVars, fired, aged, items, left, sent, outcome, calls, canceled, forced, cut, late, result>>

\* The context of the call ends. After the select nobody looks.
TimeOut(s) ==
  /\ s \notin late
  /\ late' = IF spc[s] \in {"new", "waiting"} THEN late \cup {s} ELSE late
  /\ UNCHANGED <<callerVars, queueVars, timerVars, batchVars, workerVars, drainVars, spc, result>>

\* The select sees the end of the context, and d.cancel ends Drain.Ctx.
Cancel(s) ==
  /\ spc[s] = "waiting" /\ s \in late
  /\ canceled' = TRUE /\ forced' = TRUE
  /\ spc' = [spc EXCEPT ![s] = "stopped"]
  /\ UNCHANGED <<callerVars, queueVars, timerVars, batchVars, workerVars, cut, idleCloses, late, result>>

\* Await returns after idle is closed. Its deferred cancel comes after all work.
Return(s, failed) ==
  /\ spc[s] \in {"waiting", "stopped"}
  /\ idleCloses > 0 \/ (Mistake = "no wait" /\ spc[s] = "stopped")
  /\ failed = cut
  /\ result' = [result EXCEPT ![s] = IF cut THEN "error" ELSE "nil"]
  /\ canceled' = TRUE
  /\ spc' = [spc EXCEPT ![s] = "done"]
  /\ UNCHANGED <<callerVars, queueVars, timerVars, batchVars, workerVars, forced, cut, idleCloses, late>>

-----------------------------------------------------------------------------
CallerStep(c) == Refuse(c) \/ Closed(c) \/ Add(c) \/ Receive(c) \/ GiveUp(c) \/ Abandon(c)
BatchStep(b) ==
  \/ \E how \in {"empty", "dropped", "run"} : Check(b, how)
  \/ \E how \in {"ok", "failed", "goexit", "stopped"} : FunctionEnds(b, how)
  \/ \E failed \in BOOLEAN : Settle(b, failed)
  \/ Finish(b)
ShutdownStep(s) == Cancel(s) \/ \E failed \in BOOLEAN : Return(s, failed)

Next ==
  \/ \E c \in Callers : CallerStep(c) \/ EndContext(c) \/ BatchStep(c)
  \/ Age \/ Fire \/ Expire \/ Take
  \/ \E s \in Shutdowns : Close(s) \/ TimeOut(s) \/ ShutdownStep(s)

\* Everything goes on, but nobody has to call Shutdown or to end a context.
Fairness ==
  /\ \A c \in Callers : WF_vars(CallerStep(c)) /\ WF_vars(BatchStep(c))
  /\ WF_vars(Age) /\ WF_vars(Fire) /\ WF_vars(Expire) /\ WF_vars(Take)
  /\ \A s \in Shutdowns : WF_vars(ShutdownStep(s))
Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
\* The goroutines that hold a batch.
Busy    == {b \in Callers : bpc[b] \in {"taken", "running", "returned", "finished"}}
Started(b) == bpc[b] \in {"running", "returned"} \/ outcome[b] \in {"ok", "failed", "goexit", "stopped"}

TypeOK ==
  /\ pc \in [Callers -> {"new", "waiting", "leaving", "staying", "out"}]
  /\ bpc \in [Callers -> {"none", "open", "ready", "taken", "running", "returned", "finished", "done", "forgotten"}]
  /\ spc \in [Shutdowns -> {"new", "waiting", "stopped", "done"}]
  /\ current \in Callers \cup {None}
  /\ timer => (Wait /\ current # None)
  /\ due => current # None
  /\ running = loops + Cardinality(Busy)

LimitKept == Cardinality({b \in Callers : bpc[b] = "running"}) <= Limit
SizeKept  == \A b \in Callers : Len(sent[b]) <= Size
IdleOnce  == idleCloses <= 1

\* Each caller gets the result of its own item.
OwnResult == \A c \in Callers : got[c] \in Callers \cup {"panic"} => got[c] = c

\* An item is in at most one call of f.
OneCall == \A c \in Callers : calls[c] <= 1

\* The item of a caller that got "not started" is in no call.
NotStartedIsTrue ==
  \A c, b \in Callers : got[c] = "not started" /\ Started(b) => \A i \in 1..Len(sent[b]) : sent[b][i] # c

\* With WaitForAnswer, Do never returns without a word about an item that f got.
AnswerIsCertain == Stay => \A c \in Callers : got[c] # "left"

\* f is never called without an item.
NeverForNobody == \A b \in Callers : Started(b) => sent[b] # <<>>

\* A batch starts because it is full or old, or because of Shutdown.
NotEarly ==
  \A b \in Callers : Wait /\ bpc[b] \notin {"none", "open", "ready"} => b \in aged \/ Len(items[b]) >= Size \/ closed

\* A batch that can start, and a free place under the limit, never wait for each other.
NoIdlePlace == (ready # <<>> \/ due) => running >= Limit \/ loops > 0

\* Each batch that waits for the limit has a caller. So a function that hangs does not
\* make the list grow without end. Only Shutdown can add one that has no caller.
NoneWaitsForNobody == closed \/ \A i \in 1..Len(ready) : Kept(ready[i]) # <<>>

Returned(s) == spc[s] = "done"
NothingLeft ==
  (\E s \in Shutdowns : Returned(s)) =>
    running = 0 /\ ready = <<>> /\ current = None /\ \A b \in Callers : bpc[b] \in {"none", "done", "forgotten"}

\* nil means that no batch was dropped, and none stopped because of the cancel.
NilIsTrue ==
  \A s \in Shutdowns : result[s] = "nil" => \A b \in Callers : outcome[b] \notin {"dropped", "stopped"}

\* An error means that a Shutdown canceled, and that a batch was dropped or failed.
ErrorIsTrue ==
  \A s \in Shutdowns : result[s] = "error" =>
    forced /\ \E b \in Callers : outcome[b] \in {"dropped", "stopped", "failed", "goexit"}

ShutdownEnds == \A s \in Shutdowns : (spc[s] # "new") ~> Returned(s)
CallersEnd   == \A c \in Callers : <>(pc[c] = "out")
=============================================================================
