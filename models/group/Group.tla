------------------------------- MODULE Group -------------------------------
\* Group in internal/group/group.go: workers that start on demand, callers of Go
\* that wait for a slot, and the end of Run.
\*
\* Checked with everystate 0.4.10. The number is that of distinct states. The rows
\* "also" have no config: change N, Limit and Collect to repeat them.
\*
\*   Group           4 tasks, limit 2, Run             172,826
\*   GroupAll        3 tasks, limit 2, RunAll           37,749
\*   GroupOne        5 tasks, limit 1, Run               8,314
\*   LargeGroup      5 tasks, limit 2, Run             688,321
\*   LargeGroupAll   4 tasks, limit 3, RunAll          779,163
\*   also            8 tasks, limit 1, Run, RunAll      24,679 and    54,098
\*   also            7 tasks, limit 2, Run, RunAll   4,952,007 and 9,492,617
\*   also            5 tasks, limit 3, Run, RunAll   6,618,469 and 8,283,033
\*
\* Not checked to the end: random runs (-simulate) of 12 tasks with limit 4, and of
\* 20 tasks with limit 3. They had 8 seeds each and found nothing. A time limit
\* stopped each seed after 7,000 to 12,000 runs.
EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS
  N,         \* number of calls of Go, by the body or by a task
  Limit,     \* the limit of Run
  Collect,   \* RunAll
  MayCancel, \* the parent context can end
  Mistake    \* "none", or the mistake of a Broken config

\* The names that trace.Name gives.
Tasks   == {"t" \o ToString(i) : i \in 1..N}
Callers == Tasks \cup {"body"}

VARIABLES
  next,       \* number of tasks so far
  ended,      \* the context of the group has ended
  first,      \* Group.errs[0]: who failed first, or "none"
  started,    \* Group.started
  blocked,    \* Group.blocked
  ending,     \* Group.ending
  users,      \* Gate.users
  closed,     \* Group.tasks is closed
  call,       \* call[t]: the next step of the call of Go for t
  by,         \* by[t]: who calls Go for t, until that call returns
  task,       \* task[t]: what happens to t
  ran,        \* ran[t]: how often the function of t was called
  refused,    \* refused[t]: how often t got ErrNotStarted
  body,       \* the next step of Run
  \* The other variables count workers. A worker has no name, because two
  \* workers at the same step are equal.
  respawning, \* its goroutine called Goexit, and Keep starts a new one
  looking,    \* before it loads ending
  peeking,    \* gave up its slot, before it loads blocked
  retaking,   \* saw a caller that waits, before it takes a slot again
  idle,       \* receives from tasks
  leaving     \* returned from Work, before Ended

shared  == <<started, blocked, ending, users, closed>>
workers == <<respawning, looking, peeking, retaking, idle, leaving>>
ghosts  == <<ran, refused>>
vars == <<next, ended, first, shared, call, by, task, ghosts, body, workers>>

Init ==
  /\ next = 0 /\ ended = FALSE /\ first = "none"
  /\ started = 0 /\ blocked = 0 /\ ending = FALSE /\ users = 1 /\ closed = FALSE
  /\ call = [t \in Tasks |-> "none"] /\ by = [t \in Tasks |-> "none"]
  /\ task = [t \in Tasks |-> "none"]
  /\ ran = [t \in Tasks |-> 0] /\ refused = [t \in Tasks |-> 0]
  /\ body = "runs"
  /\ respawning = 0 /\ looking = 0 /\ peeking = 0 /\ retaking = 0 /\ idle = 0 /\ leaving = 0

--------------------------------------------------------------------------------
\* Go. A caller makes one call at a time.

Free(c) ==
  /\ IF c = "body" THEN body = "runs" ELSE task[c] = "runs"
  /\ \A t \in Tasks : by[t] # c

To(t, step) == call' = [call EXCEPT ![t] = step]
\* Go returns: its caller is free again.
Back(t) == To(t, "returned") /\ by' = [by EXCEPT ![t] = "none"]
Give(t) == task' = [task EXCEPT ![t] = "given"]

\* Gate.Enter in Group.add
Enter ==
  /\ next < N
  /\ next' = next + 1
  /\ \E c \in Callers :
       LET t == "t" \o ToString(next + 1) IN
       /\ Free(c)
       /\ by' = [by EXCEPT ![t] = c]
       /\ To(t, "entered")
  /\ users' = IF Mistake = "no gate" THEN users ELSE users + 1
  /\ UNCHANGED <<ended, first, started, blocked, ending, closed, task, ghosts, body, workers>>

\* submit: is the context still alive?
Look(t) ==
  /\ call[t] = "entered"
  /\ To(t, IF ended THEN "refuse" ELSE "try")
  /\ UNCHANGED <<next, ended, first, shared, by, task, ghosts, body, workers>>

\* submit: the send that does not wait, to an idle worker
Pass(t) ==
  /\ call[t] = "try" /\ idle > 0 /\ ~closed
  /\ idle' = idle - 1
  /\ Give(t) /\ Back(t)
  /\ UNCHANGED <<next, ended, first, shared, ghosts, body, respawning, looking, peeking, retaking, leaving>>

\* submit: the default case. A worker that is idle here may not receive yet.
NoWorker(t) ==
  /\ call[t] = "try"
  /\ To(t, "slot")
  /\ UNCHANGED <<next, ended, first, shared, by, task, ghosts, body, workers>>

\* takeSlot, when it returns true. who is a task for which Go takes the slot, or a
\* worker that ends. The compare-and-swap makes it one step.
TakeSlot(who) ==
  /\ started < Limit \/ (who \in Tasks /\ call[who] = "saw room")
  /\ started' = started + 1
  /\ \/ /\ who = "worker" /\ retaking > 0
        /\ retaking' = retaking - 1 /\ idle' = idle + 1
        /\ UNCHANGED <<call, by, task>>
     \/ /\ who \in Tasks /\ call[who] = (IF Mistake = "no swap" THEN "saw room" ELSE "slot")
        /\ Give(who) /\ Back(who)
        /\ UNCHANGED <<retaking, idle>>
     \/ /\ who \in Tasks /\ call[who] = "slot again"
        /\ Give(who) /\ To(who, "unblock")
        /\ UNCHANGED <<by, retaking, idle>>
  /\ UNCHANGED <<next, ended, first, blocked, ending, users, closed, ghosts, body, respawning, looking, peeking, leaving>>

\* The mistake "no swap": the load and the add of takeSlot are two steps.
SeeRoom(t) ==
  /\ Mistake = "no swap" /\ call[t] = "slot" /\ started < Limit
  /\ To(t, "saw room")
  /\ UNCHANGED <<next, ended, first, shared, by, task, ghosts, body, workers>>

\* takeSlot, when it returns false
Full(who) ==
  /\ started >= Limit
  /\ \/ /\ who = "worker" /\ retaking > 0
        /\ retaking' = retaking - 1 /\ leaving' = leaving + 1
        /\ UNCHANGED call
     \/ /\ who \in Tasks /\ call[who] = "slot"
        /\ To(who, "block")
        /\ UNCHANGED <<retaking, leaving>>
     \/ /\ who \in Tasks /\ call[who] = "slot again"
        /\ To(who, "wait")
        /\ UNCHANGED <<retaking, leaving>>
  /\ UNCHANGED <<next, ended, first, shared, by, task, ghosts, body, respawning, looking, peeking, idle>>

\* submit: blocked.Add(1)
Block(t) ==
  /\ call[t] = "block"
  /\ blocked' = blocked + 1
  /\ To(t, IF Mistake = "caller looks first" THEN "wait" ELSE "slot again")
  /\ UNCHANGED <<next, ended, first, started, ending, users, closed, by, task, ghosts, body, workers>>

\* submit: the last select, when a worker receives t
HandOver(t) ==
  /\ call[t] = "wait" /\ idle > 0 /\ ~closed
  /\ idle' = idle - 1
  /\ Give(t) /\ To(t, "unblock")
  /\ UNCHANGED <<next, ended, first, shared, by, ghosts, body, respawning, looking, peeking, retaking, leaving>>

\* submit: the last select, when the context has ended
GiveUp(t) ==
  /\ ended /\ Mistake # "never gives up"
  /\ call[t] = "wait" \/ (Mistake = "gives up late" /\ call[t] = "unblock" /\ task[t] = "given")
  /\ To(t, "unblock and refuse")
  /\ UNCHANGED <<next, ended, first, shared, by, task, ghosts, body, workers>>

\* submit: blocked.Add(-1)
Unblock(t) ==
  /\ \/ call[t] = "unblock" /\ Back(t)
     \/ call[t] = "unblock and refuse" /\ To(t, "refuse") /\ UNCHANGED by
  /\ blocked' = blocked - 1
  /\ UNCHANGED <<next, ended, first, started, ending, users, closed, task, ghosts, body, workers>>

--------------------------------------------------------------------------------
\* Failures.

\* Group.record, under the lock, for a failure that is not an echo
Record(c, panics) ==
  /\ first' = IF first = "none" THEN c ELSE first
  /\ ended' = (ended \/ ~Collect \/ panics)

\* How a function of the user can end. An echo only says that the context ended.
Outcomes == {"ok", "fails", "panics", "exits"} \cup (IF ended THEN {"echo"} ELSE {})

\* run: the worker checks the context again, and then calls the function.
Start(t) ==
  /\ task[t] = "given"
  /\ LET late == ended /\ Mistake # "no second look" IN
       /\ task' = [task EXCEPT ![t] = IF late THEN "refuse" ELSE "runs"]
       /\ ran' = [ran EXCEPT ![t] = IF late THEN @ ELSE @ + 1]
  /\ UNCHANGED <<next, ended, first, shared, call, by, refused, body, workers>>

\* settle: Fail and then Finish. The task has ended, or it is refused by its
\* worker, or by the caller of Go.
Settle(t) ==
  \/ /\ task[t] = "runs" /\ Free(t)
     /\ \E how \in Outcomes :
          /\ IF how \in {"ok", "echo"}
               THEN UNCHANGED <<first, ended>> /\ task' = [task EXCEPT ![t] = "leaves"]
             ELSE IF Mistake = "no lock" /\ first = "none"
               THEN UNCHANGED <<first, ended>> /\ task' = [task EXCEPT ![t] = "saw no failure"]
             ELSE Record(t, how = "panics")
                  /\ task' = [task EXCEPT ![t] = IF how = "exits" THEN "leaves and exits" ELSE "leaves"]
     /\ UNCHANGED <<next, shared, call, by, ghosts, body, workers>>
  \/ /\ task[t] = "saw no failure"
     /\ first' = t /\ ended' = (ended \/ ~Collect)
     /\ task' = [task EXCEPT ![t] = "leaves"]
     /\ UNCHANGED <<next, shared, call, by, ghosts, body, workers>>
  \/ /\ task[t] = "refuse"
     /\ refused' = [refused EXCEPT ![t] = IF Mistake = "drops a task" THEN @ ELSE @ + 1]
     /\ task' = [task EXCEPT ![t] = "leaves"]
     /\ UNCHANGED <<next, ended, first, shared, call, by, ran, body, workers>>
  \/ /\ call[t] = "refuse"
     /\ refused' = [refused EXCEPT ![t] = @ + 1]
     /\ To(t, "leave")
     /\ UNCHANGED <<next, ended, first, shared, by, task, ran, body, workers>>

\* The parent context ends, possibly after a failure has ended the group.
Cancel ==
  /\ MayCancel
  /\ ended' = TRUE
  /\ UNCHANGED <<next, first, shared, call, by, task, ghosts, body, workers>>

--------------------------------------------------------------------------------
\* Group.Leave, by a caller that refused, a worker or the body. The last one
\* closes tasks. That is one step, because nobody else can act on it in between.

LeaveGate(counted) ==
  /\ users' = IF counted THEN users - 1 ELSE users
  /\ closed' = (closed \/ users' = 0)

Leave ==
  \/ \E t \in Tasks :
       /\ call[t] = "leave" /\ Back(t) /\ LeaveGate(Mistake # "no gate")
       /\ UNCHANGED <<task, body, workers>>
       /\ UNCHANGED <<next, ended, first, started, blocked, ending, ghosts>>
  \/ \E t \in Tasks :
       /\ task[t] \in {"leaves", "leaves and exits"}
       /\ LeaveGate(Mistake # "no gate")
       /\ IF task[t] = "leaves"
            THEN looking' = looking + 1 /\ UNCHANGED respawning
            ELSE respawning' = respawning + 1 /\ UNCHANGED looking
       /\ task' = [task EXCEPT ![t] = "ended"]
       /\ UNCHANGED <<call, by, body, peeking, retaking, idle, leaving>>
       /\ UNCHANGED <<next, ended, first, started, blocked, ending, ghosts>>
  \/ /\ body = "leaves" /\ LeaveGate(TRUE)
     /\ body' = "waits"
     /\ UNCHANGED <<call, by, task, workers>>
     /\ UNCHANGED <<next, ended, first, started, blocked, ending, ghosts>>

--------------------------------------------------------------------------------
\* Workers.

unchangedByWorkers == <<next, ended, first, blocked, ending, users, closed, call, by, task, ghosts, body>>

\* core.Keep after Goexit: a new goroutine calls Work without a task.
Respawn ==
  /\ respawning > 0 /\ Mistake # "no respawn"
  /\ respawning' = respawning - 1 /\ looking' = looking + 1
  /\ UNCHANGED <<unchangedByWorkers, started, peeking, retaking, idle, leaving>>

\* Work: it loads ending, and gives up its slot if the body has returned. These
\* are two steps in Go. ending never changes back, so one step is the same.
Check ==
  /\ looking > 0
  /\ looking' = looking - 1
  /\ IF ~ending THEN idle' = idle + 1 /\ UNCHANGED <<started, peeking, retaking, leaving>>
     ELSE IF Mistake = "worker looks first"
       THEN \* it loads blocked, and then gives up its slot
            /\ IF blocked = 0 THEN peeking' = peeking + 1 /\ UNCHANGED idle
                              ELSE idle' = idle + 1 /\ UNCHANGED peeking
            /\ UNCHANGED <<started, retaking, leaving>>
     ELSE started' = started - 1 /\ peeking' = peeking + 1 /\ UNCHANGED <<retaking, idle, leaving>>
  /\ UNCHANGED <<unchangedByWorkers, respawning>>

\* Work: it loads blocked.
Peek ==
  /\ peeking > 0
  /\ peeking' = peeking - 1
  /\ IF Mistake = "worker looks first"
       THEN started' = started - 1 /\ leaving' = leaving + 1 /\ UNCHANGED retaking
       ELSE /\ IF blocked = 0 THEN leaving' = leaving + 1 /\ UNCHANGED retaking
                              ELSE retaking' = retaking + 1 /\ UNCHANGED leaving
            /\ UNCHANGED started
  /\ UNCHANGED <<unchangedByWorkers, respawning, looking, idle>>

\* Work: the channel is closed.
Closed ==
  /\ idle > 0 /\ closed
  /\ idle' = idle - 1 /\ leaving' = leaving + 1
  /\ UNCHANGED <<unchangedByWorkers, started, respawning, looking, peeking, retaking>>

\* Ended
Ended ==
  /\ leaving > 0
  /\ leaving' = leaving - 1
  /\ UNCHANGED <<unchangedByWorkers, started, respawning, looking, peeking, retaking, idle>>

--------------------------------------------------------------------------------
\* Run.

\* The body ends, and Finish records its failure.
BodyEnds ==
  /\ Free("body")
  /\ body' = "ended"
  /\ \E how \in {"ok", "fails", "panics"} :
       IF how = "ok" THEN UNCHANGED <<first, ended>> ELSE Record("body", how = "panics")
  /\ UNCHANGED <<next, shared, call, by, task, ghosts, workers>>

\* Finish: ending.Store(true)
Ending ==
  /\ body = "ended"
  /\ body' = "leaves" /\ ending' = TRUE
  /\ UNCHANGED <<next, ended, first, started, blocked, users, closed, call, by, task, ghosts, workers>>

\* Tasks that a goroutine holds
Held == {t \in Tasks : task[t] \notin {"none", "ended"}}
Workers == respawning + looking + peeking + retaking + idle + leaving + Cardinality(Held)

\* Finish: workers.Wait returns. Closing the channel is one of the things that it
\* waits for.
Return ==
  /\ body = "waits" /\ closed
  /\ Workers = 0 \/ Mistake = "no wait"
  /\ body' = "returned"
  /\ UNCHANGED <<next, ended, first, shared, call, by, task, ghosts, workers>>

Program ==
  \/ Enter
  \/ \E t \in Tasks :
       \/ Look(t) \/ Pass(t) \/ NoWorker(t) \/ SeeRoom(t) \/ Block(t)
       \/ HandOver(t) \/ GiveUp(t) \/ Unblock(t) \/ Start(t) \/ Settle(t)
  \/ \E who \in Tasks \cup {"worker"} : TakeSlot(who) \/ Full(who)
  \/ Leave
  \/ Respawn \/ Check \/ Peek \/ Closed \/ Ended
  \/ BodyEnds \/ Ending \/ Return

Next == Program \/ Cancel

\* No step of the program can be undone, so it is enough that some step happens.
Spec == Init /\ [][Next]_vars /\ WF_vars(Program)

--------------------------------------------------------------------------------
\* The promises.

TypeOK ==
  /\ next \in 0..N /\ ended \in BOOLEAN /\ first \in Callers \cup {"none"}
  /\ blocked \in 0..N /\ ending \in BOOLEAN /\ users \in 0..(N + 1) /\ closed \in BOOLEAN
  /\ respawning \in Nat /\ looking \in Nat /\ peeking \in Nat
  /\ retaking \in Nat /\ idle \in Nat /\ leaving \in Nat

\* Chosen limits: never more functions than the limit.
LimitKept == Cardinality({t \in Tasks : task[t] = "runs"}) <= Limit /\ started \in 0..Limit

\* A task runs or is refused, and never both.
AtMostOnce == \A t \in Tasks : ran[t] + refused[t] <= 1
ExactlyOnce == body = "returned" => \A t \in Tasks : call[t] # "none" => ran[t] + refused[t] = 1

\* A send on a closed channel would panic.
NoSendOnClosed == closed => \A t \in Tasks : call[t] \notin {"try", "wait"}

\* Owned goroutines: nothing is left when Run returns.
NothingLeft == body = "returned" => Workers = 0 /\ users = 0 /\ \A t \in Tasks : by[t] = "none"

\* A step is possible, except in the one case that the documents warn about: each
\* slot belongs to a task that itself waits in Go.
NeverStuck ==
  (~ENABLED Program) =>
    \/ body = "returned"
    \/ ~ended /\ Cardinality({t \in Tasks : task[t] = "runs" /\ ~Free(t)}) = Limit

\* After a cancel, no function starts.
NoLateStart == [][\A t \in Tasks : ended => ran'[t] = ran[t]]_vars

\* The first failure is kept.
FirstKept == [][first # "none" => first' = first]_vars

\* Run returns if the context ends, whatever the tasks started.
Ends == <>ended => <>(body = "returned")
=============================================================================
