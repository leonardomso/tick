------------------------------ MODULE PoolTrace ------------------------------
\* Pool.tla for the recorded runs of TestPoolConforms. The log cannot show when
\* SendLater and Receive happen, because the code waits in them. All other steps
\* are in the log. n is their number, so a run cannot hide one of them.
EXTENDS Naturals

CONSTANTS Tasks, Try, Cancelable, Stuck, Workers, Queue, Shutdowns, Mistake

VARIABLES
  pc, ended, queue, closing, users, queueCloses, wpc, held, registered, hit, live,
  canceled, forced, cut, idleCloses, once, spc, late, at, result, started, finished, outcome,
  n

P == INSTANCE Pool

Logged == n' = n + 1
Hidden == n' = n

CheckCaller(t, ok)   == P!CheckCaller(t, ok) /\ Logged
CheckClosing(t, ok)  == P!CheckClosing(t, ok) /\ Logged
Enter(t)             == P!Enter(t) /\ Logged
Refuse(t)            == P!Refuse(t) /\ Logged
Send(t)              == P!Send(t) /\ Logged
Full(t)              == P!Full(t) /\ Logged
SendLater(t)         == P!SendLater(t) /\ Hidden
GiveUp(t)            == P!GiveUp(t) /\ Logged
EndContext(t)        == P!EndContext(t) /\ Logged
Leave                == P!Leave /\ Logged
CloseQueue           == P!CloseQueue /\ Logged
Receive(w)           == P!Receive(w) /\ Hidden
Gone(w)              == P!Gone(w) /\ Logged
CheckTask(w, ok)     == P!CheckTask(w, ok) /\ Logged
CheckDrain(w, ok)    == P!CheckDrain(w, ok) /\ Logged
Register(w)          == P!Register(w) /\ Logged
CheckAgain(w, ok)    == P!CheckAgain(w, ok) /\ Logged
FunctionEnds(w, how) == P!FunctionEnds(w, how) /\ Logged
Unregister(w)        == P!Unregister(w) /\ Logged
Settle(w, failed)    == P!Settle(w, failed) /\ Logged
Stop(w)              == P!Stop(w) /\ Logged
Close(s)             == P!Close(s) /\ Logged
Await(s)             == P!Await(s) /\ Logged
TimeOut(s)           == P!TimeOut(s) /\ Logged
Cancel(s)            == P!Cancel(s) /\ Logged
Return(s, failed)    == P!Return(s, failed) /\ Logged

Init == P!Init /\ n = 0
Next ==
  \/ Leave \/ CloseQueue
  \/ \E t \in Tasks :
       \/ Enter(t) \/ Refuse(t) \/ Send(t) \/ Full(t) \/ SendLater(t) \/ GiveUp(t) \/ EndContext(t)
       \/ \E ok \in BOOLEAN : CheckCaller(t, ok) \/ CheckClosing(t, ok)
  \/ \E w \in P!Ids :
       \/ Receive(w) \/ Gone(w) \/ Register(w) \/ Unregister(w) \/ Stop(w)
       \/ \E b \in BOOLEAN : CheckTask(w, b) \/ CheckDrain(w, b) \/ CheckAgain(w, b) \/ Settle(w, b)
       \/ \E how \in P!Outcomes : FunctionEnds(w, how)
  \/ \E s \in Shutdowns :
       \/ Close(s) \/ Await(s) \/ TimeOut(s) \/ Cancel(s)
       \/ \E failed \in BOOLEAN : Return(s, failed)
Spec == Init /\ [][Next]_<<P!vars, n>>

Promises ==
  /\ P!TypeOK /\ P!OneEnding /\ P!LimitKept /\ P!NoSendOnClosed /\ P!ClosedOnce /\ P!IdleOnce
  /\ P!NothingLeft /\ P!NilIsTrue /\ P!ErrorIsTrue /\ P!CancelReaches
=============================================================================
