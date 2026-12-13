------------------------------- MODULE Changes -------------------------------
\* How guard.Breaker calls OnChange, in change, tell and tellAll of guard/breaker.go.
\*
\* A goroutine changes the state under the lock, and puts the change in a list. Then it
\* takes the lock again to tell. If another goroutine tells already, it leaves the change
\* to that one. OnChange itself runs without the lock.
\*
\* Checked with everystate 0.4.10:
\*   Callers  Changes  distinct states
\*      3        4          156    Changes.cfg
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
  Callers, \* the goroutines that use the breaker
  Changes, \* how often the state changes at most
  Mistake  \* "none", or the mistake of a Broken config

VARIABLES
  changed, \* how often the state has changed. The changes have the numbers 1, 2, ...
  list,    \* Breaker.changes
  telling, \* Breaker.telling
  pc,      \* where each caller is: "idle", "tells" before tell, or "calls" in OnChange
  has,     \* the change that the caller gives to OnChange, or 0
  told     \* the changes that OnChange got, in order

vars == <<changed, list, telling, pc, has, told>>

Init ==
  /\ changed = 0 /\ list = <<>> /\ telling = FALSE /\ told = <<>>
  /\ pc = [c \in Callers |-> "idle"] /\ has = [c \in Callers |-> 0]

\* A critical section of admit or settle that changes the state
Change(c) ==
  /\ pc[c] = "idle" /\ changed < Changes
  /\ changed' = changed + 1 /\ list' = Append(list, changed + 1)
  /\ pc' = [pc EXCEPT ![c] = "tells"]
  /\ UNCHANGED <<telling, has, told>>

\* The caller takes the next change out of the list, or ends. Both are under the lock.
Take(c) ==
  IF list = <<>>
  THEN pc' = [pc EXCEPT ![c] = "idle"] /\ telling' = FALSE /\ has' = [has EXCEPT ![c] = 0] /\ UNCHANGED list
  ELSE pc' = [pc EXCEPT ![c] = "calls"] /\ telling' = TRUE /\ has' = [has EXCEPT ![c] = Head(list)] /\ list' = Tail(list)

\* The start of tell
Tell(c) ==
  /\ pc[c] = "tells"
  /\ IF telling /\ Mistake # "no turn"
     THEN pc' = [pc EXCEPT ![c] = "idle"] /\ UNCHANGED <<list, telling, has>>
     ELSE Take(c)
  /\ UNCHANGED <<changed, told>>

\* OnChange returns, or it panics or calls Goexit. The caller then looks at the list again.
Called(c) ==
  /\ pc[c] = "calls"
  /\ told' = Append(told, has[c])
  /\ IF Mistake = "one each"
     THEN pc' = [pc EXCEPT ![c] = "idle"] /\ telling' = FALSE /\ has' = [has EXCEPT ![c] = 0] /\ UNCHANGED list
     ELSE Take(c)
  /\ UNCHANGED changed

Next == \E c \in Callers : Change(c) \/ Tell(c) \/ Called(c)
Spec == Init /\ [][Next]_vars /\ \A c \in Callers : WF_vars(Tell(c) \/ Called(c))

\* ---- the promises ----

\* OnChange gets each change once, and in order.
InOrder == \A i \in DOMAIN told : told[i] = i

\* Two calls of OnChange never run at the same time.
OneAtATime == Cardinality({c \in Callers : pc[c] = "calls"}) <= 1

\* When nobody uses the breaker, OnChange knows all the changes.
NothingMissing == (\A c \in Callers : pc[c] = "idle") => Len(told) = changed

\* OnChange gets each change some time later.
AllTold == \A n \in 1..Changes : (changed >= n) ~> (Len(told) >= n)
=============================================================================
