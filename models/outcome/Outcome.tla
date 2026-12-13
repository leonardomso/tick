------------------------------- MODULE Outcome -------------------------------
\* Which errors of its tasks a group returns: internal/group/outcome.go, with
\* core.Split and core.BesideCancel in internal/core/meaning.go, and the end of a loop in
\* internal/loop/loop.go.
\*
\* An error is a set of facts here: one error can say several things, with errors.Join or
\* with two %w. tick must never throw a failure away because the same error also says
\* something harmless, such as the end of the context.
\*
\* Checked with everystate 0.4.10. Each size has 3 tasks, of which one is a loop:
\*   Mode      distinct states
\*   "first"     31,190    Outcome.cfg
\*   "all"       30,180    OutcomeAll.cfg
\*   "join"     31,190    OutcomeJoin.cfg
EXTENDS FiniteSets, Sequences, Naturals

CONSTANTS
  Tasks,
  Loops,   \* those of them that are a Loop or an Every
  Mode,    \* "first" for Run, "all" for RunAll, "join" for RunJoin and a Scope
  Mistake  \* "none", or the mistake of a Broken config

\* What an error can say:
\*   "failure"  something went wrong that nobody else knows
\*   "panic"    a panic
\*   "cancel"   the context of the group has ended
\*   "words"    what the task did at that moment, as in "copy table users: ..."
\*   "stop"     ErrStop, for a loop
Own    == {"failure", "panic"}
Facts  == Own \cup {"cancel", "words", "stop"}

VARIABLES
  said,   \* said[t]: the facts in the error of t, or {"runs"}
  ended,  \* who has ended the context: "nobody", "parent", "owner" or "failure"
  errs,   \* outcome.errs: the tasks whose error is kept, in order
  cut,    \* outcome.cut: the parent cut work
  words,  \* outcome.words
  order,  \* the tasks with a failure of their own, in the order in which they ended
  cutOff  \* the tasks that the parent has cut, for the properties

vars == <<said, ended, errs, cut, words, order, cutOff>>

Init ==
  /\ said = [t \in Tasks |-> {"runs"}] /\ ended = "nobody"
  /\ errs = <<>> /\ cut = FALSE /\ words = FALSE /\ order = <<>> /\ cutOff = {}

\* The errors that a task can return. Nobody adds words to nothing.
Possible(t) == {f \in SUBSET Facts :
  /\ "cancel" \in f => ended # "nobody"
  /\ "stop" \in f => t \in Loops
  /\ "words" \in f => "cancel" \in f}

\* What is left of an error after the loop. ErrStop and a cancel are its normal end.
AfterLoop(t, f) ==
  LET rest == f \ {"stop"} IN
  IF t \notin Loops THEN f
  ELSE IF Mistake = "stop hides" /\ "stop" \in f THEN {}
  ELSE IF Mistake = "cancel ends a loop" /\ "cancel" \in f THEN {}
  ELSE IF f \cap Own = {} THEN {} ELSE rest

\* outcome.record
Ends(t) == \E f \in Possible(t) :
  LET left  == AfterLoop(t, f)
      own   == IF Mistake = "cancel hides" /\ "cancel" \in left THEN {} ELSE left \cap Own
      keeps == own # {} /\ (Mode # "first" \/ errs = <<>> \/ "panic" \in own)
      stops == own # {} /\ (Mode # "all" \/ "panic" \in own)
  IN
  /\ said[t] = {"runs"} /\ said' = [said EXCEPT ![t] = f]
  /\ errs' = IF keeps THEN Append(errs, t) ELSE errs
  /\ cut' = (cut \/ (left # {} /\ (ended = "parent" \/ (Mistake = "owner cuts" /\ ended = "owner"))))
  /\ words' = (words \/ (Mistake # "no words" /\ ended = "parent" /\ own = {} /\ "words" \in left))
  /\ ended' = IF stops /\ ended = "nobody" THEN "failure" ELSE ended
  /\ order' = IF f \cap Own # {} THEN Append(order, t) ELSE order
  /\ cutOff' = IF ended = "parent" /\ t \notin Loops /\ "cancel" \in f THEN cutOff \cup {t} ELSE cutOff

\* The context of the caller ends, or the owner of a Scope calls Cancel.
EndContext(who) ==
  /\ ended = "nobody" /\ ended' = who
  /\ UNCHANGED <<said, errs, cut, words, order, cutOff>>

Next == (\E t \in Tasks : Ends(t)) \/ (\E who \in {"parent", "owner"} : EndContext(who))
Spec == Init /\ [][Next]_vars

-------------------------------------------------------------------------------
Kept      == {errs[i] : i \in DOMAIN errs}
Failed(t) == said[t] \cap Own # {}

TypeOK ==
  /\ said \in [Tasks -> {{"runs"}} \cup SUBSET Facts]
  /\ ended \in {"nobody", "parent", "owner", "failure"}
  /\ cut \in BOOLEAN /\ words \in BOOLEAN

\* RunAll, RunJoin and a Scope return each failure, whatever else its error says.
NothingHidden == Mode # "first" => \A t \in Tasks : Failed(t) => t \in Kept

\* Run returns the first failure and each panic.
FirstKept == order # <<>> => errs # <<>> /\ errs[1] = order[1]
PanicsKept == \A t \in Tasks : Failed(t) /\ "panic" \in said[t] => t \in Kept

\* Only a failure is returned as one.
NoFalseFailure == \A t \in Kept : Failed(t)

\* If the parent cut a task, the error says so. It also says what the task did.
CutIsTold  == cutOff # {} => cut
WordsAreTold == (\E t \in cutOff : "words" \in said[t] /\ ~Failed(t)) => words

\* The owner of a scope that cancels gets no error for that.
OwnerIsNoFailure == ended = "owner" => ~cut

\* A failure stops the others, except in RunAll, where only a panic does.
FailureCancels ==
  \A t \in Kept : (Mode # "all" \/ "panic" \in said[t]) => ended # "nobody"
=============================================================================
