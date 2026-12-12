-------------------------------- MODULE Race --------------------------------
\* race.Run in internal/race/race.go, and contest.Contest in
\* internal/contest/contest.go: copies of a task of which the first success wins.
\*
\* A step of the model is a part of the code that holds Contest.mu, or that is
\* one operation on a channel or a context. The number of tasks and the limit are
\* chosen in the first state, so one run checks all the smaller sizes too.
\*
\* Checked with everystate 0.4.10. The number is that of distinct states.
\*
\*   Race, RaceStubborn                         1 to 3 tasks, limit 1 to 3        22,552
\*   LargeRaceReturns, LargeRaceStubborn        1 to 4 tasks, limit 1 to 4       570,099
\*   LargeRace, without liveness                1 to 5 tasks, limit 1 to 5    14,961,028
\*   Runs.conf, -simulate                       1 to 12 tasks, limit 1 to 12  4,000,000 runs, 20 seeds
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
  cut,       \* Contest.cut, or an error of Skip that says the same
  held,      \* slots in use
  next,      \* the loop of Run: the task that it starts next
  loop,      \* what the loop of Run does
  copy,      \* each copy. early is FALSE if it failed after the parent ended
  decisions, \* how often the contest was decided
  reports,   \* how often the panic of each copy was reported
  result

vars == <<tasks, limit, parent, canceled, closed, winner, fatal, failed, cut, held, next, loop, copy,
          decisions, reports, result>>
contest == <<canceled, closed, winner, fatal, failed, cut, decisions>>

None == MaxTasks
NoResult == [kind |-> "none", canceled |-> FALSE, notStarted |-> FALSE]
Tasks == 0..(tasks - 1)

Init ==
  /\ tasks \in 1..MaxTasks /\ limit \in 1..MaxLimit
  /\ parent = FALSE /\ canceled = FALSE /\ closed = FALSE
  /\ winner = None /\ fatal = None /\ failed = {} /\ cut = FALSE
  /\ held = 0 /\ next = 0 /\ loop = "slot"
  /\ copy = [i \in Ids |-> [pc |-> "none", out |-> "none", early |-> FALSE]]
  /\ decisions = 0 /\ reports = [i \in Ids |-> 0] /\ result = NoResult

Over == parent \/ canceled

\* The context of the caller ends.
ParentEnd ==
  /\ ~parent /\ loop # "returned"
  /\ parent' = TRUE
  /\ UNCHANGED <<tasks, limit, contest, held, next, loop, copy, reports, result>>

(***************************************************************************)
(* The loop of race.Run                                                    *)
(***************************************************************************)

Slot ==
  /\ loop = "slot"
  /\ held < limit \/ Mistake = "noLimit"
  /\ held' = held + 1 /\ loop' = "begin"
  /\ UNCHANGED <<tasks, limit, parent, contest, next, copy, reports, result>>

After(i, then) == /\ next' = i + 1
                  /\ loop' = IF i + 1 = tasks THEN "wait" ELSE then

\* Begin, when it returns true.
Begin(i) ==
  /\ loop = "begin" /\ i = next /\ ~Over /\ ~closed
  /\ copy' = [copy EXCEPT ![i].pc = "run"]
  /\ After(i, "slot")
  /\ UNCHANGED <<tasks, limit, parent, contest, held, reports, result>>

\* Begin, when it returns false. The loop then has a slot, or saw Contest.Over.
Refuse ==
  /\ loop \in {"slot", "begin"} /\ Over
  /\ loop' = "skip"
  /\ UNCHANGED <<tasks, limit, parent, contest, held, next, copy, reports, result>>

Skip(i) ==
  /\ loop = "skip" /\ i = next
  /\ copy' = [copy EXCEPT ![i].pc = IF closed THEN "dropped" ELSE "skipped"]
  /\ cut' = (cut \/ ~closed)
  /\ After(i, "skip")
  /\ UNCHANGED <<tasks, limit, parent, canceled, closed, winner, fatal, failed, decisions, held, reports, result>>

\* Result. The error says that the context ended only if this cut some work.
Result ==
  /\ loop = "wait"
  /\ (\A i \in Tasks : copy[i].pc \in {"gone", "skipped", "dropped"}) \/ Mistake = "noWait"
  /\ loop' = "returned"
  /\ result' = [kind |-> IF winner # None THEN "won" ELSE IF fatal # None THEN "panic" ELSE "failed",
                canceled |-> /\ winner = None /\ fatal = None
                             /\ IF Mistake = "lookLate" THEN parent ELSE cut,
                notStarted |-> /\ winner = None /\ fatal = None
                               /\ \E i \in Tasks : copy[i].pc = "skipped"
                               /\ failed = {} \/ Mistake = "noMarkRan"]
  /\ UNCHANGED <<tasks, limit, parent, contest, held, next, copy, reports>>

(***************************************************************************)
(* A copy                                                                  *)
(***************************************************************************)

\* Run: the function of the copy has returned, panicked or ended its goroutine.
\* Then parentCut looks if the parent has ended. The end of the function itself is
\* not a step, because nobody sees it.
End(i, out) ==
  /\ copy[i].pc = "run"
  /\ copy' = [copy EXCEPT ![i] = [pc |-> "end", out |-> out, early |-> out = "ok" \/ ~parent]]
  /\ UNCHANGED <<tasks, limit, parent, contest, held, next, loop, reports, result>>

Decide == /\ closed' = TRUE
          /\ canceled' = (Mistake # "noCancel")
          /\ decisions' = decisions + 1

\* finish, up to the unlock.
Finish(i) ==
  LET out == copy[i].out
      late == closed /\ Mistake # "twoWinners" IN
  /\ copy[i].pc = "end"
  /\ copy' = [copy EXCEPT ![i].pc = IF out = "panic" /\ late /\ Mistake # "dropLate" THEN "report" ELSE "release"]
  /\ IF ~late /\ out # "error" THEN Decide ELSE UNCHANGED <<closed, canceled, decisions>>
  /\ winner' = IF ~late /\ out = "ok" THEN i ELSE winner
  /\ fatal' = IF ~late /\ out = "panic" THEN i ELSE fatal
  /\ failed' = IF ~late /\ out = "error" THEN failed \cup {i} ELSE failed
  /\ cut' = (cut \/ (~late /\ out = "error" /\ ~copy[i].early))
  /\ UNCHANGED <<tasks, limit, parent, held, next, loop, reports, result>>

\* ReportAll in finish.
Report(i) ==
  /\ copy[i].pc = "report"
  /\ copy' = [copy EXCEPT ![i].pc = "release"]
  /\ reports' = [reports EXCEPT ![i] = @ + 1]
  /\ UNCHANGED <<tasks, limit, parent, contest, held, next, loop, result>>

\* The copy gives back its slot, and its goroutine ends.
Release(i) ==
  /\ copy[i].pc = "release"
  /\ copy' = [copy EXCEPT ![i].pc = "gone"]
  /\ held' = IF Mistake = "keepSlot" THEN held ELSE held - 1
  /\ UNCHANGED <<tasks, limit, parent, contest, next, loop, reports, result>>

(***************************************************************************)

Outs == {"ok", "error", "panic"}
LoopStep == Slot \/ Refuse \/ Result \/ (\E i \in Ids : Begin(i)) \/ (\E i \in Ids : Skip(i))
CopyStep(i) == Finish(i) \/ Report(i) \/ Release(i)
Next ==
  \/ ParentEnd \/ Slot \/ Refuse \/ Result
  \/ \E i \in Ids : Begin(i)
  \/ \E i \in Ids : Skip(i)
  \/ \E i \in Ids, out \in Outs : End(i, out)
  \/ \E i \in Ids : Finish(i)
  \/ \E i \in Ids : Report(i)
  \/ \E i \in Ids : Release(i)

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
  /\ held \in 0..limit \/ Mistake = "noLimit"
  /\ next \in 0..MaxTasks /\ loop \in {"slot", "begin", "skip", "wait", "returned"}
  /\ copy \in [Ids -> [pc : {"none", "run", "end", "report", "release", "gone", "skipped", "dropped"},
                       out : Outs \cup {"none"}, early : BOOLEAN]]

AtMostOneWinner == decisions <= 1
AtMostLimit == Cardinality({i \in Ids : copy[i].pc \in {"run", "end", "report", "release"}}) <= limit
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
