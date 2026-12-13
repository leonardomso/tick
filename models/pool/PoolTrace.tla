------------------------------ MODULE PoolTrace ------------------------------
\* Pool.tla for the recorded runs of TestPoolConforms. Every step is in the log, with
\* the counts of the workers after it. n is the number of the step, so a run cannot
\* hide one.
EXTENDS Naturals

CONSTANTS Tasks, Keys, Try, Cancelable, Stuck, Workers, Queue, Shutdowns, Drains, Mistake

VARIABLES
  pc, ended, waited, ready, behind, callers, closed, idle, coming, leaving, resting, ahead, wpc, held, registered, hit, live, ending,
  canceled, forced, cut, idleCloses, spc, late, at, result, started, finished, outcome,
  n

P == INSTANCE Pool

Logged == n' = n + 1

CheckCaller(t, ok)        == P!CheckCaller(t, ok) /\ Logged
Submit(t, how, calls)     == P!Submit(t, how, calls) /\ Logged
GiveUp(t)                 == P!GiveUp(t) /\ Logged
Answer(t)                 == P!Answer(t) /\ Logged
EndContext(t)             == P!EndContext(t) /\ Logged
Next1(w, got, who, calls) == P!Next1(w, got, who, calls) /\ Logged
Drop(t, who, calls)       == P!Drop(t, who, calls) /\ Logged
DropEnds(t)               == P!DropEnds(t) /\ Logged
Gone                      == P!Gone /\ Logged
Sweep(k)                  == P!Sweep(k) /\ Logged
CheckTask(w, ok)          == P!CheckTask(w, ok) /\ Logged
CheckDrain(w, ok)         == P!CheckDrain(w, ok) /\ Logged
Register(w)               == P!Register(w) /\ Logged
CheckAgain(w, ok)         == P!CheckAgain(w, ok) /\ Logged
FunctionEnds(w, how)      == P!FunctionEnds(w, how) /\ Logged
Unregister(w)             == P!Unregister(w) /\ Logged
Settle(w, failed)         == P!Settle(w, failed) /\ Logged
Stop(w)                   == P!Stop(w) /\ Logged
Close(s)                  == P!Close(s) /\ Logged
Await(s)                  == P!Await(s) /\ Logged
TimeOut(s)                == P!TimeOut(s) /\ Logged
Cancel(s)                 == P!Cancel(s) /\ Logged
GoAway(s)                 == P!GoAway(s) /\ Logged
Return(s, failed)         == P!Return(s, failed) /\ Logged

Init == P!Init /\ n = 0
Next ==
  \/ \E t \in Tasks :
       \/ GiveUp(t) \/ Answer(t) \/ EndContext(t) \/ DropEnds(t)
       \/ \E who \in P!Whos, calls \in BOOLEAN : Drop(t, who, calls)
       \/ \E ok \in BOOLEAN : CheckCaller(t, ok)
       \/ \E how \in P!Answers, calls \in BOOLEAN : Submit(t, how, calls)
  \/ Gone \/ \E k \in 0..Workers : Sweep(k)
  \/ \E w \in P!Ids :
       \/ \E got \in P!Gets, who \in P!Whos, calls \in BOOLEAN : Next1(w, got, who, calls)
       \/ Register(w) \/ Unregister(w) \/ Stop(w)
       \/ \E b \in BOOLEAN : CheckTask(w, b) \/ CheckDrain(w, b) \/ CheckAgain(w, b) \/ Settle(w, b)
       \/ \E how \in P!Outcomes : FunctionEnds(w, how)
  \/ \E s \in Shutdowns :
       \/ Close(s) \/ Await(s) \/ TimeOut(s) \/ Cancel(s) \/ GoAway(s)
       \/ \E failed \in BOOLEAN : Return(s, failed)
Spec == Init /\ [][Next]_<<P!vars, n>>

Promises ==
  /\ P!TypeOK /\ P!OneEnding /\ P!LimitKept /\ P!QueueKept /\ P!IdleOnce /\ P!KeyOrder /\ P!NothingLost
  /\ P!NoIdleWorker /\ P!BusyKey /\ P!NoIdlePlace /\ P!NothingLeft /\ P!NilIsTrue /\ P!ErrorIsTrue
  /\ P!CancelReaches /\ P!DrainCancelsNothing
=============================================================================
