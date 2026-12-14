------------------------------- MODULE Group -------------------------------
\* Group in internal/group: the slots and the workers in scheduler.go, the callers of
\* Go that wait for a slot, and the end of Run. With Outside > 0 it is the group of a Scope
\* in scope.go: the body is the time until the first Close or Drain, and others start tasks
\* whenever they want.
\*
\* Each step under the lock of the scheduler is one action here.
\*
\* Checked with everystate 0.4.10. The number is that of distinct states.
\*
\*   Group           4 tasks, limit 2, Run              53,152
\*   GroupAll        3 tasks, limit 2, RunAll           11,752
\*   GroupOne        5 tasks, limit 1, Run               4,045
\*   LargeGroup      5 tasks, limit 2, Run             224,187
\*   GroupScope      3 tasks, limit 2, Open            101,729
\*   GroupScopeOne   3 tasks, limit 1, Open             90,882
\*   LargeGroupAll   4 tasks, limit 3, RunAll          176,984
\*   LargeGroupScope 4 tasks, limit 2, Open          2,068,933
\*
\* The sizes with Open have one call of Close and one of Drain.
EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS
  N,         \* number of calls of Go, by the body or by a task
  Limit,     \* the limit of Run
  Collect,   \* RunAll
  MayCancel, \* the parent context can end, or the owner of the scope cancels
  Outside,   \* the number of goroutines that call Go of a scope, or 0 for Run
  Closes,    \* the number of calls of Close, or 0 for Run
  Drains,    \* the number of calls of Drain
  Mistake    \* "none", or the mistake of a Broken config

\* The names that trace.Name gives.
Tasks   == {"t" \o ToString(i) : i \in 1..N}
Others  == {"o" \o ToString(i) : i \in 1..Outside}
Callers == Tasks \cup {"body"} \cup Others
Scope   == Outside > 0
Closers == {"c" \o ToString(i) : i \in 1..Closes}
Drainers == {"d" \o ToString(i) : i \in 1..Drains}
Enders  == Closers \cup Drainers

VARIABLES
  next,       \* number of tasks so far
  ended,      \* the context of the group has ended
  first,      \* outcome.errs[0]: who failed first, or "none"
  held,       \* scheduler.held
  users,      \* scheduler.users
  ending,     \* scheduler.ending
  shut,       \* scheduler.shut: the scope was closed, so no task can come
  closed,     \* scheduler.closed
  ready,      \* scheduler.ready
  queue,      \* the callers that wait, from scheduler.first on
  call,       \* call[t]: the next step of the call of Go for t
  by,         \* by[t]: who calls Go for t, until that call returns
  task,       \* task[t]: what happens to t
  ran,        \* ran[t]: how often the function of t was called
  refused,    \* refused[t]: how often t got ErrNotStarted
  body,       \* the next step of Run
  end,        \* end[c]: what the call c of Close or Drain does
  cleaned,    \* how often the cleanups ran
  \* The other variables count workers. A worker has no name, because two
  \* workers at the same step are equal.
  coming,     \* scheduler.coming: new, or woken
  respawning, \* its goroutine called Goexit, and work starts a new one
  looking,    \* its task has ended, and it calls scheduler.next
  idle,       \* scheduler.idle: waits for scheduler.wake
  leaving     \* returned from next without a task

shared  == <<held, users, ending, shut, closed, ready, queue>>
workers == <<coming, respawning, looking, idle, leaving>>
ghosts  == <<ran, refused>>
owners  == <<body, end, cleaned>>
vars == <<next, ended, first, shared, call, by, task, ghosts, owners, workers>>

Init ==
  /\ next = 0 /\ ended = FALSE /\ first = "none"
  /\ held = 0 /\ users = 1 /\ ending = Scope /\ shut = FALSE /\ closed = FALSE
  /\ ready = <<>> /\ queue = <<>>
  /\ call = [t \in Tasks |-> "none"] /\ by = [t \in Tasks |-> "none"]
  /\ task = [t \in Tasks |-> "none"]
  /\ ran = [t \in Tasks |-> 0] /\ refused = [t \in Tasks |-> 0]
  /\ body = "runs" /\ end = [c \in Enders |-> "none"] /\ cleaned = 0
  /\ coming = 0 /\ respawning = 0 /\ looking = 0 /\ idle = 0 /\ leaving = 0

--------------------------------------------------------------------------------
\* Go. A caller makes one call at a time.

Free(c) ==
  /\ IF c = "body" THEN body = "runs" ELSE IF c \in Others THEN TRUE ELSE task[c] = "runs"
  /\ \A t \in Tasks : by[t] # c

To(t, step) == call' = [call EXCEPT ![t] = step]
\* Go returns: its caller is free again.
Back(t) == To(t, "returned") /\ by' = [by EXCEPT ![t] = "none"]

\* scheduler.call: enough workers come for the tasks in ready. The code decides how
\* many, from the number of CPUs and from how short the last task was. The model
\* allows each choice, but at least one worker must come.
Call(rest) ==
  \/ /\ coming > 0 \/ Mistake = "calls nobody"
     /\ coming' = coming /\ idle' = idle
  \/ /\ coming < Len(rest)
     /\ coming' = coming + 1
     /\ idle' = IF idle > 0 THEN idle - 1 ELSE 0

\* The scheduler takes no new task. For Run, NoneTooLate says that this cannot happen.
Refuses == closed \/ (shut /\ Mistake # "late runs")

\* scheduler.submit or scheduler.enter, when the scope has been closed. The task gets
\* ErrClosed, and the scope does not wait for it.
Late(t) ==
  /\ Scope /\ call[t] \in {"enter", "submit"} /\ Refuses
  /\ refused' = [refused EXCEPT ![t] = @ + 1]
  /\ Back(t)
  /\ UNCHANGED <<next, ended, first, shared, task, ran, owners, workers>>

\* Group.add: is the context still alive?
Look(t) ==
  /\ next < N /\ t = "t" \o ToString(next + 1)
  /\ next' = next + 1
  /\ \E c \in Callers : Free(c) /\ by' = [by EXCEPT ![t] = c]
  /\ To(t, IF ended THEN "enter" ELSE "submit")
  /\ UNCHANGED <<ended, first, shared, task, ghosts, owners, workers>>

\* scheduler.enter, for a task that is refused
Enter(t) ==
  /\ call[t] = "enter" /\ ~Refuses
  /\ users' = users + 1
  /\ To(t, "refuse")
  /\ UNCHANGED <<next, ended, first, held, ending, shut, closed, ready, queue, by, task, ghosts, owners, workers>>

\* scheduler.submit, when a slot is free
Admit(t) ==
  /\ call[t] = "submit" /\ ~Refuses
  /\ held < Limit
  /\ held' = held + 1
  /\ users' = IF Mistake = "no gate" THEN users ELSE users + 1
  /\ ready' = Append(ready, t)
  /\ Call(ready')
  /\ task' = [task EXCEPT ![t] = "ready"] /\ Back(t)
  /\ UNCHANGED <<next, ended, first, ending, shut, closed, queue, ghosts, owners, respawning, looking, leaving>>

\* scheduler.submit, when no slot is free
Wait(t) ==
  /\ call[t] = "submit" /\ ~Refuses
  /\ held >= Limit
  /\ users' = users + 1
  /\ queue' = Append(queue, t)
  /\ To(t, "wait")
  /\ UNCHANGED <<next, ended, first, held, ending, shut, closed, ready, by, task, ghosts, owners, workers>>

\* scheduler.submit, after a worker gave it a slot
Resume(t) ==
  /\ call[t] = "admitted" /\ Back(t)
  /\ UNCHANGED <<next, ended, first, shared, task, ghosts, owners, workers>>

\* scheduler.giveUp, when it returns true. In Go the caller stays in the queue, and
\* nextCaller skips it. That is the same.
GiveUp(t) ==
  /\ ended /\ Mistake # "never gives up"
  /\ call[t] = "wait" \/ (Mistake = "gives up late" /\ call[t] = "admitted")
  /\ queue' = SelectSeq(queue, LAMBDA u : u # t)
  /\ To(t, "refuse")
  /\ UNCHANGED <<next, ended, first, held, users, ending, shut, closed, ready, by, task, ghosts, owners, workers>>

--------------------------------------------------------------------------------
\* Failures.

\* outcome.record, under the lock, for a failure that is not an echo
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
  /\ UNCHANGED <<next, ended, first, shared, call, by, refused, owners, workers>>

\* settle: Fail and then Finish. The task has ended, or it is refused by its
\* worker, or by the caller of Go.
Settle(t) ==
  \/ /\ task[t] = "runs" /\ Free(t)
     /\ \E how \in Outcomes :
          /\ IF how \in {"ok", "echo"} THEN UNCHANGED <<first, ended>>
             ELSE IF Mistake = "no lock" /\ first = "none" THEN UNCHANGED <<first, ended>>
             ELSE Record(t, how = "panics")
          /\ task' = [task EXCEPT ![t] =
               IF how \notin {"ok", "echo"} /\ Mistake = "no lock" /\ first = "none"
                 THEN "saw no failure" ELSE "ended"]
          /\ IF task'[t] # "ended" THEN UNCHANGED <<respawning, looking>>
             ELSE IF how = "exits" THEN respawning' = respawning + 1 /\ UNCHANGED looking
             ELSE looking' = looking + 1 /\ UNCHANGED respawning
     /\ UNCHANGED <<next, shared, call, by, ghosts, owners, coming, idle, leaving>>
  \/ /\ task[t] = "saw no failure"
     /\ first' = t /\ ended' = (ended \/ ~Collect)
     /\ task' = [task EXCEPT ![t] = "ended"] /\ looking' = looking + 1
     /\ UNCHANGED <<next, shared, call, by, ghosts, owners, coming, respawning, idle, leaving>>
  \/ /\ task[t] = "refuse"
     /\ refused' = [refused EXCEPT ![t] = IF Mistake = "drops a task" THEN @ ELSE @ + 1]
     /\ task' = [task EXCEPT ![t] = "ended"] /\ looking' = looking + 1
     /\ UNCHANGED <<next, ended, first, shared, call, by, ran, owners, coming, respawning, idle, leaving>>
  \/ /\ call[t] = "refuse"
     /\ refused' = [refused EXCEPT ![t] = @ + 1]
     /\ To(t, "leave")
     /\ UNCHANGED <<next, ended, first, shared, by, task, ran, owners, workers>>

\* The parent context ends, possibly after a failure has ended the group. The group also
\* releases its context after the last task.
Cancel ==
  /\ MayCancel \/ (Scope /\ closed)
  /\ ended' = TRUE
  /\ UNCHANGED <<next, first, shared, call, by, task, ghosts, owners, workers>>

--------------------------------------------------------------------------------
\* scheduler.leaveLocked: the last one closes the scheduler.
LeaveLocked(n) == users' = n /\ closed' = (closed \/ n = 0)

\* scheduler.leave, by a caller of Go that refused its task
Leave(t) ==
  /\ call[t] = "leave" /\ Back(t) /\ LeaveLocked(users - 1)
  /\ UNCHANGED <<next, ended, first, held, ending, shut, ready, queue, task, ghosts, owners, workers>>

--------------------------------------------------------------------------------
\* Workers. Each one calls scheduler.next, which does one of three things: Take, Idle
\* or Quit. done says that the worker had a task. Then next first gives back the slot
\* of that task: scheduler.release.

\* A worker whose goroutine was ended by Goexit has a new one.
Respawn ==
  /\ respawning > 0 /\ Mistake # "no respawn"
  /\ respawning' = respawning - 1 /\ looking' = looking + 1
  /\ UNCHANGED <<next, ended, first, shared, call, by, task, ghosts, owners, coming, idle, leaving>>

\* The caller that gets the free slot, or "none". The mistake: the slot stays free.
Heir == IF queue = <<>> \/ Mistake = "forgets the caller" THEN "none" ELSE Head(queue)
\* ready after the release
Filled == IF Heir = "none" THEN ready ELSE Append(ready, Heir)

Release ==
  /\ looking > 0 /\ looking' = looking - 1
  /\ LeaveLocked(IF Mistake = "no gate" THEN users ELSE users - 1)
  /\ held' = IF Heir = "none" \/ Mistake = "counts no slot" THEN held - 1 ELSE held
  /\ queue' = IF Heir = "none" THEN queue ELSE Tail(queue)
  /\ call' = IF Heir = "none" THEN call ELSE [call EXCEPT ![Heir] = "admitted"]

NoRelease == UNCHANGED <<looking, users, closed, held, queue, call>>

\* A worker that had no task: a new one, one that was called, or one that waited
\* until the end.
Came(woken) ==
  /\ NoRelease
  /\ IF woken THEN closed /\ idle > 0 ELSE coming > 0

Take(t, done) ==
  LET now  == IF done THEN Filled ELSE ready
      rest == Tail(now) IN
  /\ now # <<>> /\ t = Head(now)
  /\ IF done THEN Release ELSE Came(FALSE)
  /\ ready' = rest
  \* Call(rest), for a worker that itself may be one of those that came
  /\ LET came == IF done THEN coming ELSE coming - 1 IN
       \/ /\ rest = <<>> \/ came > 0 \/ Mistake = "calls nobody"
          /\ coming' = came /\ idle' = idle
       \/ /\ came < Len(rest)
          /\ \E k \in 1..(Len(rest) - came) :
               /\ coming' = came + k
               /\ idle' = IF idle > k THEN idle - k ELSE 0
  /\ task' = [u \in Tasks |-> IF u = t THEN "given" ELSE IF done /\ u = Heir THEN "ready" ELSE task[u]]
  /\ UNCHANGED <<next, ended, first, ending, shut, by, ghosts, owners, respawning, leaving>>

Idle ==
  /\ Release /\ Filled = <<>> /\ ready' = ready
  /\ ~ending /\ ~closed'
  /\ idle' = idle + 1
  /\ UNCHANGED <<next, ended, first, ending, shut, by, task, ghosts, owners, coming, respawning, leaving>>

Quit(done) ==
  /\ IF done
       THEN Release /\ Filled = <<>> /\ (ending \/ closed') /\ UNCHANGED <<coming, idle>>
       ELSE /\ ready = <<>>
            /\ \/ Came(FALSE) /\ coming' = coming - 1 /\ UNCHANGED idle
               \/ Came(TRUE) /\ Mistake # "wakes nobody" /\ idle' = idle - 1 /\ UNCHANGED coming
  /\ ready' = ready
  /\ leaving' = leaving + 1
  /\ UNCHANGED <<next, ended, first, ending, shut, by, task, ghosts, owners, respawning>>

\* The deferred function of work
Ended ==
  /\ leaving > 0
  /\ leaving' = leaving - 1
  /\ UNCHANGED <<next, ended, first, shared, call, by, task, ghosts, owners, coming, respawning, looking, idle>>

--------------------------------------------------------------------------------
\* Run.

\* The body ends, and Finish records its failure. Close of a scope has none.
BodyEnds ==
  /\ Free("body")
  /\ body' = "ended"
  /\ \E how \in (IF Scope THEN {"ok"} ELSE {"ok", "fails", "panics"}) :
       IF how = "ok" THEN UNCHANGED <<first, ended>> ELSE Record("body", how = "panics")
  /\ UNCHANGED <<next, shared, call, by, task, ghosts, end, cleaned, workers>>

\* scheduler.end
Ending ==
  /\ body = "ended"
  /\ body' = "waits" /\ ending' = TRUE /\ shut' = Scope
  /\ LeaveLocked(users - 1)
  /\ UNCHANGED <<next, ended, first, held, ready, queue, call, by, task, ghosts, end, cleaned, workers>>

\* Tasks that a goroutine holds
Given == {t \in Tasks : task[t] \notin {"none", "ready", "ended"}}
Workers == coming + respawning + looking + idle + leaving + Cardinality(Given)

\* Finish, or clean for a scope: workers.Wait returns, and the cleanups run. Closing is one
\* of the things that it waits for. In a scope, one of the calls that wait does it.
Return ==
  /\ body = "waits" \/ (Mistake = "cleans twice" /\ body = "returned")
  /\ closed
  /\ Scope => \E c \in Enders : end[c] = "waits"
  /\ Workers = 0 \/ Mistake = "no wait"
  /\ body' = "returned" /\ cleaned' = cleaned + 1
  /\ UNCHANGED <<next, ended, first, shared, call, by, task, ghosts, end, workers>>

--------------------------------------------------------------------------------
\* Close and Drain. BodyEnds and Ending are the first step of the first of these calls.

Shut == Scope /\ body \in {"waits", "returned"}

\* Each step is one of some call of a kind, "close" or "drain". It does not say which one,
\* because two calls of one kind are equal.
Calls(kind) == IF kind = "close" THEN Closers ELSE Drainers

\* refuse has returned. The call now waits for the last task.
Waits(kind) ==
  /\ Shut
  /\ \E c \in Calls(kind) : end[c] = "none" /\ end' = [end EXCEPT ![c] = "waits"]
  /\ UNCHANGED <<next, ended, first, shared, call, by, task, ghosts, body, cleaned, workers>>

\* scheduler.unfinished: the context of a Drain has ended, and a task has not.
DrainGivesUp ==
  /\ ~closed
  /\ \E c \in Drainers : end[c] = "waits" /\ end' = [end EXCEPT ![c] = "gave up"]
  /\ ended' = (ended \/ Mistake = "drain cancels")
  /\ shut' = (shut /\ Mistake # "drain reopens")
  /\ UNCHANGED <<next, first, held, users, ending, closed, ready, queue, call, by, task, ghosts, body, cleaned, workers>>

\* The call returns the final error.
Returns(kind) ==
  /\ body = "returned" \/ (Mistake = "trusts the drain" /\ \E d \in Drainers : end[d] = "gave up")
  /\ \E c \in Calls(kind) : end[c] = "waits" /\ end' = [end EXCEPT ![c] = "returned"]
  /\ UNCHANGED <<next, ended, first, shared, call, by, task, ghosts, body, cleaned, workers>>

Program ==
  \/ \E t \in Tasks :
       \/ Look(t) \/ Enter(t) \/ Admit(t) \/ Wait(t) \/ Resume(t) \/ GiveUp(t)
       \/ Late(t) \/ Start(t) \/ Settle(t) \/ Leave(t)
       \/ \E done \in BOOLEAN : Take(t, done)
  \/ Respawn \/ Idle \/ Ended
  \/ \E done \in BOOLEAN : Quit(done)
  \/ BodyEnds \/ Ending \/ Return
  \/ \E kind \in {"close", "drain"} : Waits(kind) \/ Returns(kind)

Next == Program \/ Cancel \/ DrainGivesUp

\* No step of the program can be undone, so it is enough that some step happens.
Spec == Init /\ [][Next]_vars /\ WF_vars(Program)

--------------------------------------------------------------------------------
\* The promises.

TypeOK ==
  /\ next \in 0..N /\ ended \in BOOLEAN /\ first \in Callers \cup {"none"}
  /\ ending \in BOOLEAN /\ users \in 0..(N + 1) /\ closed \in BOOLEAN
  /\ coming \in Nat /\ respawning \in Nat /\ looking \in Nat /\ idle \in Nat /\ leaving \in Nat
  /\ held = Len(ready) + looking + respawning + Cardinality(Given)

\* Chosen limits: never more functions than the limit, and no more workers.
LimitKept ==
  /\ Cardinality({t \in Tasks : task[t] = "runs"}) <= Limit /\ held \in 0..Limit
  /\ Workers - leaving <= Limit

\* A task that has a slot also gets a worker, even if no other task ends.
SomebodyComes == ready # <<>> => coming > 0

\* A caller waits only if all slots are taken.
NoNeedlessWait == queue # <<>> => held = Limit

\* A task runs or is refused, and never both.
AtMostOnce == \A t \in Tasks : ran[t] + refused[t] <= 1
ExactlyOnce == body = "returned" =>
  \A t \in Tasks : call[t] \notin {"none", "enter", "submit"} => ran[t] + refused[t] = 1

\* Go panics if the group has closed. That must not happen while Run still waits.
NoneTooLate == closed => \A t \in Tasks : call[t] \in {"none", "returned"}

\* Owned goroutines: nothing is left when Run returns. A call of Go from outside of a scope
\* can still be on its way. Then its task has already ended, or it gets ErrClosed.
NothingLeft == body = "returned" =>
  /\ Workers = 0 /\ users = 0
  /\ \A t \in Tasks : by[t] = "none" \/ (by[t] \in Others /\ call[t] \in {"enter", "submit", "admitted"})

\* An open scope without a task holds no goroutine that waits.
NoIdleGoroutine == Scope => idle = 0

\* A step is possible, except in the one case that the documents warn about: each
\* slot belongs to a task that itself waits in Go.
NeverStuck ==
  (~ENABLED Program) =>
    \/ body = "returned"
    \/ ~ended /\ Cardinality({t \in Tasks : task[t] = "runs" /\ ~Free(t)}) = Limit

\* After a cancel, no function starts.
NoLateStart == [][\A t \in Tasks : ended => ran'[t] = ran[t]]_vars

\* A task that comes after the first Close or Drain never runs, also if the Drain has given up.
\* A call of Go that already waits for the limit is not refused.
RefusesAfterClose ==
  [][\A t \in Tasks : Shut /\ call[t] \in {"enter", "submit"} => task'[t] = "none" /\ call'[t] # "wait"]_vars

\* A Drain that gives up cancels no task.
DrainCancelsNothing ==
  [][(\E c \in Drainers : end[c] = "waits" /\ end'[c] = "gave up") => ended' = ended]_vars

\* A Close, or a Drain that returns the final error, has waited for each task, also after a
\* Drain that gave up.
WaitsForAll == \A c \in Enders : end[c] = "returned" => closed /\ Workers = 0 /\ cleaned = 1

\* No task runs beside the cleanups, and they run once.
CleansOnce == cleaned <= 1 /\ (cleaned = 1 => Workers = 0)

\* The first failure is kept.
FirstKept == [][first # "none" => first' = first]_vars

\* Run returns if the context ends, whatever the tasks started.
Ends == <>ended => <>(body = "returned")

\* The same for each Close. A Drain can also give up.
CallsEnd == <>ended => <>(\A c \in Enders : end[c] \in {"gave up", "returned"})
=============================================================================
