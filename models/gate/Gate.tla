-------------------------------- MODULE Gate --------------------------------
\* core.Gate in internal/core/worker.go: the last user closes the resource.
EXTENDS Naturals

CONSTANTS MaxEnters, CheckClosed

VARIABLES
  users,   \* Gate.users
  entered, \* bounds the model
  closes   \* how often Leave told a user to close the resource

vars == <<users, entered, closes>>

\* Open: the owner is in.
Init == users = 1 /\ entered = 0 /\ closes = 0

\* Enter, when it returns true. The compare-and-swap makes it one step.
Enter ==
  /\ entered < MaxEnters
  /\ CheckClosed => users > 0
  /\ users' = users + 1
  /\ entered' = entered + 1
  /\ UNCHANGED closes

\* Enter, when it returns false. A user that is refused goes away.
Refuse ==
  /\ CheckClosed /\ users = 0
  /\ entered < MaxEnters
  /\ entered' = entered + 1
  /\ UNCHANGED <<users, closes>>

\* Leave. It returns true to the user that makes the count 0.
Leave ==
  /\ users > 0
  /\ users' = users - 1
  /\ closes' = IF users = 1 THEN closes + 1 ELSE closes
  /\ UNCHANGED entered

Next == Enter \/ Refuse \/ Leave
Spec == Init /\ [][Next]_vars /\ WF_vars(Leave)

TypeOK == users \in 0..(MaxEnters + 1) /\ entered \in 0..MaxEnters /\ closes \in Nat

ClosedOnce       == closes <= 1
OpenWhileUsed    == users > 0 => closes = 0
EventuallyClosed == <>(closes = 1)
=============================================================================
