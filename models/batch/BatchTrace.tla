----------------------------- MODULE BatchTrace -----------------------------
\* Batch.tla for the recorded runs of TestBatcherConforms. The log cannot show
\* when the actions below with Hidden happen. All other steps are in the log. n is
\* their number, so a run cannot hide one of them. The log has no Receive, because
\* only the caller sees it.
EXTENDS Naturals

CONSTANTS Callers, Impatient, Size, Wait, Limit, Shutdowns, Stay, Mistake

VARIABLES
  pc, ended, in, got, closed, current, due, ready, running, timer, fired, aged,
  items, left, sent, bpc, outcome, calls, loops,
  canceled, forced, cut, idleCloses, spc, late, result,
  n

B == INSTANCE Batch

Logged == n' = n + 1
Hidden == n' = n

Closed(c)            == B!Closed(c) /\ Logged
Add(c)               == B!Add(c) /\ Logged
EndContext(c)        == B!EndContext(c) /\ Logged
GiveUp(c)            == B!GiveUp(c) /\ Logged
Abandon(c)           == B!Abandon(c) /\ Logged
Age                  == B!Age /\ Hidden
Fire                 == B!Fire /\ Hidden
Expire               == B!Expire /\ Logged
Take                 == B!Take /\ Logged
Check(b, how)        == B!Check(b, how) /\ Logged
FunctionEnds(b, how) == B!FunctionEnds(b, how) /\ Logged
Settle(b, failed)    == B!Settle(b, failed) /\ Logged
Finish(b)            == B!Finish(b) /\ Hidden
Close(s)             == B!Close(s) /\ Logged
TimeOut(s)           == B!TimeOut(s) /\ Logged
Cancel(s)            == B!Cancel(s) /\ Logged
Return(s, failed)    == B!Return(s, failed) /\ Logged

Init == B!Init /\ n = 0
Next ==
  \/ Age \/ Fire \/ Expire \/ Take
  \/ \E c \in Callers :
       \/ Closed(c) \/ Add(c) \/ EndContext(c) \/ GiveUp(c) \/ Abandon(c) \/ Finish(c)
       \/ \E how \in {"empty", "dropped", "run"} : Check(c, how)
       \/ \E how \in {"ok", "failed", "goexit", "stopped"} : FunctionEnds(c, how)
       \/ \E failed \in BOOLEAN : Settle(c, failed)
  \/ \E s \in Shutdowns :
       \/ Close(s) \/ TimeOut(s) \/ Cancel(s)
       \/ \E failed \in BOOLEAN : Return(s, failed)
Spec == Init /\ [][Next]_<<B!vars, n>>

Promises ==
  /\ B!TypeOK /\ B!LimitKept /\ B!SizeKept /\ B!IdleOnce /\ B!OwnResult /\ B!OneCall
  /\ B!NotStartedIsTrue /\ B!NeverForNobody /\ B!NotEarly /\ B!NoIdlePlace /\ B!NoneWaitsForNobody
  /\ B!NothingLeft /\ B!NilIsTrue /\ B!ErrorIsTrue
=============================================================================
