-------------------------------- MODULE Race --------------------------------
\* race.Run in internal/race/race.go: copies of a task of which the first success
\* wins. Contest in internal/contest/contest.go starts them and waits for them.
\*
\* A step of the model is a part of the code that holds Contest.mu, or that is
\* one operation on a context. The number of tasks and the limit are
\* chosen in the first state, so one run checks all the smaller sizes too.
\*
\* Checked with everystate 0.4.10. The number is that of distinct states.
\*
\*   Race, RaceStubborn                         1 to 3 tasks, limit 1 to 3         8,495
\*   LargeRaceReturns, LargeRaceStubborn        1 to 4 tasks, limit 1 to 4       140,475
\*   LargeRace, without liveness                1 to 5 tasks, limit 1 to 5     2,582,150
\*   Runs.conf, for recorded runs               1 to 12 tasks, limit 1 to 12
EXTENDS Naturals, FiniteSets

CONSTANTS MaxTasks, MaxLimit, Mistake

Ids == 0..(MaxTasks - 1)

VARIABLES
  tasks, limit,
  parent,    \* the context of the caller has ended
  canceled,  \* Contest.cancel was called
  closed,    \* Contest.closed
  winner,    \* the copy of Contest.val, or MaxTasks
  fatal,     \* the copy of Contest.fatal, or MaxTasks
  failed,    \* the copies in Contest.errs that ran
  cut,       \* Contest.cut, or an error of start that says the same
  live,      \* Contest.live
  next,      \* the loop of Run: the task that it starts next
  loop,      \* what Run does
  copy,      \* each copy. early is FALSE if it failed after the parent ended
  decisions, \* how often the contest was decided
  reports,   \* how often the panic of each copy was reported
  result

vars == <<tasks, limit, parent, canceled, closed, winner, fatal, failed, cut, live, next, loop, copy,
          decisions, reports, result>>
contest == <<canceled, closed, winner, fatal, failed, cut, decisions>>

None == MaxTasks
NoResult == [kind |-> "none", canceled |-> FALSE, notStarted |-> FALSE]
Tasks == 0..(tasks - 1)

Init ==
  /\ tasks \in 1..MaxTasks /\ limit \in 1..MaxLimit
  /\ parent = FALSE /\ canceled = FALSE /\ closed = FALSE
  /\ winner = None /\ fatal = None /\ failed = {} /\ cut = FALSE
  /\ live = 0 /\ next = 0 /\ loop = "start"
  /\ copy = [i \in Ids |-> [pc |-> "none", out |-> "none", early |-> FALSE]]
  /\ decisions = 0 /\ reports = [i \in Ids |-> 0] /\ result = NoResult

Over == parent \/ canceled

\* The context of the caller ends.
ParentEnd ==
  /\ ~parent /\ loop # "returned"
  /\ parent' = TRUE
  /\ UNCHANGED <<tasks, limit, contest, live, next, loop, copy, reports, result>>

(***************************************************************************)
(* race.Run                                                                *)
(***************************************************************************)

After(i) == /\ next' = i + 1
            /\ loop' = IF i + 1 = tasks THEN "wait" ELSE "start"

\* start, when it returns true. await lets it pass only if there is room. After the
\* wait nothing can take that room, because only this loop starts copies.
Begin(i) ==
  /\ loop = "start" /\ i = next /\ ~Over
  /\ live < limit \/ Mistake = "noLimit"
  /\ copy' = [copy EXCEPT ![i].pc = "run"] /\ live' = live + 1
  /\ After(i)
  /\ UNCHANGED <<tasks, limit, parent, contest, reports, result>>

\* start, when it returns false. await has room, or saw the end of the context.
Refuse(i) ==
  /\ loop = "start" /\ i = next /\ Over
  /\ copy' = [copy EXCEPT ![i].pc = IF closed THEN "dropped" ELSE "skipped"]
  /\ cut' = (cut \/ ~closed)
  /\ After(i)
  /\ UNCHANGED <<tasks, limit, parent, canceled, closed, winner, fatal, failed, decisions, live, reports, result>>

\* Result, up to the unlock. It waits for all copies, and cancels the context to
\* release it.
Halt ==
  /\ loop = "wait"
  /\ live = 0 \/ Mistake = "noWait"
  /\ loop' = "halted" /\ canceled' = TRUE
  /\ UNCHANGED <<tasks, limit, parent, closed, winner, fatal, failed, cut, decisions, live, next, copy, reports, result>>

\* outcome. The error says that the context ended only if this cut some work.
Result ==
  /\ loop = "halted"
  /\ loop' = "returned"
  /\ result' = [kind |-> IF winner # None THEN "won" ELSE IF fatal # None THEN "panic" ELSE "failed",
                canceled |-> /\ winner = None /\ fatal = None
                             /\ IF Mistake = "lookLate" THEN parent ELSE cut,
                notStarted |-> /\ winner = None /\ fatal = None
                               /\ \E i \in Tasks : copy[i].pc = "skipped"
                               /\ failed = {} \/ Mistake = "noMarkRan"]
  /\ UNCHANGED <<tasks, limit, parent, contest, live, next, copy, reports>>

(***************************************************************************)
(* A copy                                                                  *)
(***************************************************************************)

\* run: the function of the copy has returned, panicked or ended its goroutine.
\* Then finish looks if the parent has ended. The end of the function itself is
\* not a step, because nobody sees it.
End(i, out) ==
  /\ copy[i].pc = "run"
  /\ copy' = [copy EXCEPT ![i] = [pc |-> "end", out |-> out, early |-> out = "ok" \/ ~parent]]
  /\ UNCHANGED <<tasks, limit, parent, contest, live, next, loop, reports, result>>

Decide == /\ closed' = TRUE
          /\ canceled' = (Mistake # "noCancel")
          /\ decisions' = decisions + 1

\* leave. The goroutine of the copy ends.
Leaves == live' = IF Mistake = "keepSlot" THEN live ELSE live - 1

\* finish, up to the unlock.
Finish(i) ==
  LET out == copy[i].out
      late == closed /\ Mistake # "twoWinners" IN
  /\ copy[i].pc = "end"
  /\ copy' = [copy EXCEPT ![i].pc = IF out = "panic" /\ late /\ Mistake # "dropLate" THEN "report" ELSE "gone"]
  /\ IF copy'[i].pc = "gone" THEN Leaves ELSE UNCHANGED live
  /\ IF ~late /\ out # "error" THEN Decide ELSE UNCHANGED <<closed, canceled, decisions>>
  /\ winner' = IF ~late /\ out = "ok" THEN i ELSE winner
  /\ fatal' = IF ~late /\ out = "panic" THEN i ELSE fatal
  /\ failed' = IF ~late /\ out = "error" THEN failed \cup {i} ELSE failed
  /\ cut' = (cut \/ (~late /\ out = "error" /\ ~copy[i].early))
  /\ UNCHANGED <<tasks, limit, parent, next, loop, reports, result>>

\* ReportAll in finish.
Report(i) ==
  /\ copy[i].pc = "report"
  /\ copy' = [copy EXCEPT ![i].pc = "leave"]
  /\ reports' = [reports EXCEPT ![i] = @ + 1]
  /\ UNCHANGED <<tasks, limit, parent, contest, live, next, loop, result>>

\* leaveLate, after the report.
Leave(i) ==
  /\ copy[i].pc = "leave"
  /\ copy' = [copy EXCEPT ![i].pc = "gone"] /\ Leaves
  /\ UNCHANGED <<tasks, limit, parent, contest, next, loop, reports, result>>

(***************************************************************************)

Outs == {"ok", "error", "panic"}
LoopStep == Halt \/ Result \/ (\E i \in Ids : Begin(i)) \/ (\E i \in Ids : Refuse(i))
CopyStep(i) == Finish(i) \/ Report(i) \/ Leave(i)
Next ==
  \/ ParentEnd \/ Halt \/ Result
  \/ \E i \in Ids : Begin(i)
  \/ \E i \in Ids : Refuse(i)
  \/ \E i \in Ids, out \in Outs : End(i, out)
  \/ \E i \in Ids : Finish(i)
  \/ \E i \in Ids : Report(i)
  \/ \E i \in Ids : Leave(i)

Steps == WF_vars(LoopStep) /\ \A i \in Ids : WF_vars(CopyStep(i))
\* The tasks end.
Spec == Init /\ [][Next]_vars /\ Steps /\ \A i \in Ids : WF_vars(\E out \in Outs : End(i, out))
\* The tasks end only if a cancel tells them to.
SpecStubborn == /\ Init /\ [][Next]_vars /\ Steps
                /\ \A i \in Ids : WF_vars(Over /\ \E out \in Outs : End(i, out))

TypeOK ==
  /\ tasks \in 1..MaxTasks /\ limit \in 1..MaxLimit
  /\ {parent, canceled, closed, cut} \subseteq BOOLEAN
  /\ winner \in 0..MaxTasks /\ fatal \in 0..MaxTasks /\ failed \subseteq Ids
  /\ live \in 0..limit \/ Mistake = "noLimit"
  /\ next \in 0..MaxTasks /\ loop \in {"start", "wait", "halted", "returned"}
  /\ copy \in [Ids -> [pc : {"none", "run", "end", "report", "leave", "gone", "skipped", "dropped"},
                       out : Outs \cup {"none"}, early : BOOLEAN]]

AtMostOneWinner == decisions <= 1
AtMostLimit == Cardinality({i \in Ids : copy[i].pc \in {"run", "end", "report", "leave"}}) <= limit
\* Owned goroutines: Race returns after all the copies.
WaitsForAll ==
  loop = "returned" => \A i \in Tasks : copy[i].pc \in {"gone", "skipped", "dropped"}
\* Loud panics: each one is returned or reported, and not both.
PanicsOnce ==
  loop = "returned" => \A i \in Tasks : copy[i].out = "panic" /\ copy[i].pc = "gone" =>
    reports[i] + (IF result.kind = "panic" /\ fatal = i THEN 1 ELSE 0) = 1
\* Honest cancels. Work is cut if it did not start, or ended after the parent.
CancelIsHonest ==
  loop = "returned" /\ result.kind = "failed" =>
    (result.canceled <=> \E i \in Tasks : copy[i].pc = "skipped" \/ (copy[i].pc = "gone" /\ ~copy[i].early))
NotStartedIsHonest ==
  loop = "returned" => (result.notStarted <=> \A i \in Tasks : copy[i].pc = "skipped")
\* Race fails only if no copy had a success or a panic.
NothingIsLost ==
  loop = "returned" /\ result.kind = "failed" => \A i \in Tasks : copy[i].out \notin {"ok", "panic"}

RaceReturns == <>(loop = "returned")
\* If the parent ends or the race is decided, Race returns.
CanceledRaceReturns == (parent \/ closed) ~> (loop = "returned")
=============================================================================
