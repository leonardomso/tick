-------------------------------- MODULE Lost --------------------------------
\* The report of an error that nobody read: WatchError, seen and collected in
\* internal/core/lost.go, and Task.failure in internal/core/task.go.
\*
\* A reader finds the error in the task, and then marks it as read. Go can take the memory
\* of the task as soon as no later code uses the task. That can be between the two steps.
\* So the reader must keep the task until it has marked the error.
\*
\* Checked with everystate 0.4.10:
\*   Readers  distinct states
\*      1            8    LostOne.cfg
\*      3          152    Lost.cfg
EXTENDS FiniteSets, TLC

CONSTANTS
  Readers, \* the goroutines that have the failed task. Each one can read its error
  Mistake  \* "none", or the mistake of a Broken config

VARIABLES
  pc,        \* pc[r]: "has" the task, "looked", "marked", or "dropped" the task
  got,       \* the readers that got the error
  read,      \* lostError.read
  collected, \* the garbage collector has taken the task, and collected() has run
  reported   \* the error was reported as lost

vars == <<pc, got, read, collected, reported>>

Init ==
  /\ pc = [r \in Readers |-> "has"] /\ got = {}
  /\ read = FALSE /\ collected = FALSE /\ reported = FALSE

To(r, where) == pc' = [pc EXCEPT ![r] = where]

\* The start of seen: the reader has the error, and not its mark yet.
Look == \E r \in Readers :
  /\ pc[r] = "has" /\ To(r, "looked")
  /\ UNCHANGED <<got, read, collected, reported>>

\* The swap in seen. The reader returns the error.
Mark == \E r \in Readers :
  /\ pc[r] = "looked" /\ To(r, "marked")
  /\ read' = IF Mistake = "no mark" THEN read ELSE TRUE
  /\ got' = got \cup {r}
  /\ UNCHANGED <<collected, reported>>

\* A reader does not need the task any more, with or without a look at its error.
Drop == \E r \in Readers :
  /\ pc[r] \in {"has", "marked"} /\ To(r, "dropped")
  /\ UNCHANGED <<got, read, collected, reported>>

\* The readers that keep the task in memory. Without runtime.KeepAlive, one that has the
\* error does not.
Keep == {r \in Readers : pc[r] = "has" \/ (pc[r] = "looked" /\ Mistake # "no keep")}

\* collected, which the garbage collector calls for a task that nobody can reach.
Collect(seen) ==
  /\ ~collected /\ Keep = {} /\ collected' = TRUE
  /\ seen = read
  /\ reported' = (~read \/ Mistake = "reports all")
  /\ UNCHANGED <<pc, got, read>>

CollectAny == \E seen \in BOOLEAN : Collect(seen)
Next == Look \/ Mark \/ Drop \/ \E seen \in BOOLEAN : Collect(seen)
Spec == Init /\ [][Next]_vars /\ WF_vars(Mark) /\ WF_vars(CollectAny)

TypeOK ==
  /\ pc \in [Readers -> {"has", "looked", "marked", "dropped"}]
  /\ got \subseteq Readers /\ read \in BOOLEAN /\ collected \in BOOLEAN /\ reported \in BOOLEAN

\* An error that somebody got, or is about to get, is never reported as lost.
NoFalseReport == reported => got = {} /\ \A r \in Readers : pc[r] # "looked"

\* The report reads the context and the hook. The first mark clears them, without a lock.
\* So they must never both happen.
NoRace == ~(reported /\ read)

\* If nobody reads the error, it is reported.
NothingLost == (\A r \in Readers : pc[r] = "dropped") ~> (got # {} \/ reported)
=============================================================================
