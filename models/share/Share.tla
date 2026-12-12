------------------------------- MODULE Share -------------------------------
\* share.Share in share/share.go: callers that ask for the same key at the same
\* time wait for one call.
\*
\* A step of the model is a part of the code that holds Share.mu or graph, or
\* that is one operation on a channel or a context. A Share has no state of its
\* own apart from its lock and its map, and no step uses the locks of two
\* Shares. So a key of the model stands for a pair of a Share and a key, and the
\* model covers several Shares too.
\*
\* Checked with everystate 0.4.10. The number is that of distinct states. "total"
\* says that a number is not used again, so that runs have an end.
\*
\*   Share, ShareStubborn    3 Dos, 2 calls, 2 keys, 1 ask                     116,681
\*   ShareHook               3 Dos, 2 calls, 1 key, a Do in Panicked            32,037
\*   ShareNaN                3 Dos, 2 calls, 2 keys, one of them NaN            70,153
\*   ShareOrphans            3 Dos, 2 calls, 2 keys, no liveness               271,433
\*   LargeShare              4 Dos, 3 calls, 2 keys, total, no liveness      7,342,165
\*   LargeShareForever       4 Dos, 2 calls, 2 keys, 2 asks                  1,844,545
\*   LargeShareKeys          3 Dos, 3 calls, 3 keys, 2 asks, total           9,923,509
\*   LargeShareStubborn      3 Dos, 3 calls, 2 keys, 2 asks, total           2,709,259
\*   LargeShareHook          3 Dos, 3 calls, 1 key, a Do in Panicked         1,242,175
\*   LargeShareNaN           3 Dos, 3 calls, 2 keys, 2 asks, total           1,132,446
\*   LargeShareOrphans       4 Dos, 2 calls, 2 keys, 2 asks, no liveness     6,392,257
\*   Runs.conf, -simulate    12 Dos, 12 calls, 3 keys, 3 asks, total        400,000 runs, 20 seeds
\* Not checked to the end: 4 Dos, 4 calls, 2 keys and 2 asks, total. The search
\* found nothing in 17,685,525 states, and then had no memory left.
EXTENDS Naturals, FiniteSets

CONSTANTS
  MaxDos,    \* calls of Do at the same time, or in total if Reuse is FALSE
  MaxCalls,  \* calls at the same time, or in total if Reuse is FALSE
  MaxKeys,
  NaNs,      \* the keys that are not equal to themselves
  MaxAsks,   \* how often one call may call Do
  Deadlines, \* a Do in a call can have a context that ends before that of the call
  Orphans,   \* a function can return while a Do that it started still runs
  HookAsks,  \* Panicked can call Do for the key that just failed, with no context
  SilentEnds, \* a context ends in the same step in which its caller leaves, as in a recorded run
  Reuse,     \* a number is free again after its Do or its call, so runs have no end
  Mistake    \* "none", or what is wrong on purpose

Dos   == 1..MaxDos
Calls == 1..MaxCalls
Keys  == 1..MaxKeys

VARIABLES
  do,    \* each Do
  call,  \* each call
  calls, \* Share.calls: the call that a new caller joins, or 0
  waits, \* node.waits: how often call n waits for call t
  bad    \* what a caller got although it must not

vars == <<do, call, calls, waits, bad>>

\* by is the call in the context of the Do, and host the call that waits for the
\* Do. They differ only if the function passes a context that it did not get.
NoDo   == [pc |-> "new", by |-> 0, host |-> 0, key |-> 0, on |-> 0, ended |-> FALSE]
Gone   == IF Reuse THEN NoDo ELSE [NoDo EXCEPT !.pc = "returned"]
NoCall == [fn |-> "none", key |-> 0, callers |-> 0, canceled |-> FALSE, echo |-> FALSE, asks |-> 0]

Min(S) == CHOOSE x \in S : \A y \in S : x <= y
NewDos   == {d \in Dos : do[d].pc = "new"}
NewCalls == {c \in Calls : call[c].fn = "none"}

\* Sets do and call. With Reuse, a call that nothing points to is free again.
Set(newDo, newCall) ==
  /\ do' = newDo
  /\ call' = [c \in Calls |->
       IF /\ Reuse
          /\ newCall[c].fn = "ended"
          /\ \A d \in Dos : c \notin {newDo[d].by, newDo[d].host, newDo[d].on}
       THEN NoCall ELSE newCall[c]]

Init ==
  /\ do = [d \in Dos |-> NoDo]
  /\ call = [c \in Calls |-> NoCall]
  /\ calls = [k \in Keys |-> 0]
  /\ waits = [n \in Calls |-> [t \in Calls |-> 0]]
  /\ bad = "none"

\* The context of a Do ends with the context of the call that made it.
Ended(d) ==
  \/ do[d].ended
  \/ do[d].by # 0 /\ (call[do[d].by].canceled \/ call[do[d].by].fn = "ended")

\* What node.reaches finds, with edges in place of node.waits.
RECURSIVE Closure(_, _)
Closure(S, edges) ==
  LET more == {e[2] : e \in {x \in edges : x[1] \in S}} IN
  IF more \subseteq S THEN S ELSE Closure(S \cup more, edges)
Reaches(from, to, edges) == to \in Closure({from}, edges)

Waits == {e \in Calls \X Calls : waits[e[1]][e[2]] > 0}
\* The truth about who waits: calls with a Do that has not returned.
Open == {<<do[d].by, do[d].on>> : d \in {x \in Dos : do[x].by # 0 /\ do[x].on # 0}}

(***************************************************************************)
(* Do                                                                      *)
(***************************************************************************)

\* Who calls Do: somebody outside all calls (0), or the function of call p.
Asks(p) == p # 0 => call[p].fn = "running" /\ call[p].asks < MaxAsks
\* Hook.Panicked of a call, which calls Do with context.Background().
HookCanAsk(h) == HookAsks /\ call[h].fn = "report" /\ call[h].asks < MaxAsks

Asked(h) == IF h = 0 THEN call ELSE [call EXCEPT ![h].asks = @ + 1]

AddWait(n, t) ==
  waits' = IF n = 0 THEN waits
           ELSE [waits EXCEPT ![n][t] = IF Mistake = "waitsAreASet" THEN 1 ELSE @ + 1]

IsCycle(p, k) ==
  /\ calls[k] # 0 /\ p # 0
  /\ Mistake # "noCycleCheck"
  /\ Reaches(calls[k], p, Waits)

\* The look at ctx before join is another step, so the context can already have
\* ended. For the model, this is the same as a context that ends after the step.
Old(p, h, k) ==
  LET c == calls[k]
      d == Min(NewDos) IN
  /\ c # 0 /\ NewDos # {}
  /\ do' = [do EXCEPT ![d] = [pc |-> "wait", by |-> p, host |-> h, key |-> k, on |-> c, ended |-> FALSE]]
  /\ call' = [Asked(h) EXCEPT ![c].callers = @ + 1]
  /\ AddWait(p, c)
  /\ UNCHANGED <<calls, bad>>
New(p, h, k) ==
  LET c == Min(NewCalls)
      d == Min(NewDos) IN
  /\ calls[k] = 0 /\ NewDos # {} /\ NewCalls # {}
  /\ do' = [do EXCEPT ![d] = [pc |-> "wait", by |-> p, host |-> h, key |-> k, on |-> c, ended |-> FALSE]]
  /\ call' = [Asked(h) EXCEPT ![c] = [NoCall EXCEPT !.fn = "running", !.key = k, !.callers = 1]]
  /\ calls' = IF k \in NaNs THEN calls ELSE [calls EXCEPT ![k] = c]
  /\ AddWait(p, c)
  /\ UNCHANGED bad

\* join, if a call for the key runs and does not wait for the caller.
JoinOld(p, k) == Asks(p) /\ ~IsCycle(p, k) /\ Old(p, p, k)
\* join, if it starts a call.
JoinNew(p, k) == Asks(p) /\ New(p, p, k)
\* join, if it returns ErrCycle.
Cycle(p, k) ==
  /\ Asks(p) /\ IsCycle(p, k)
  /\ bad' = IF Reaches(calls[k], p, Open) THEN bad ELSE "a cycle that is none"
  /\ call' = Asked(p)
  /\ UNCHANGED <<do, calls, waits>>
\* The same for the key of call h, from its hook.
HookJoinsOld(h) == HookCanAsk(h) /\ Old(0, h, call[h].key)
HookJoinsNew(h) == HookCanAsk(h) /\ New(0, h, call[h].key)

\* The context of the caller ends. The end of the context of a call is Cancel.
EndCtx(d) ==
  /\ ~SilentEnds /\ do[d].pc = "wait" /\ ~Ended(d)
  /\ do[d].by = 0 \/ Deadlines
  /\ do' = [do EXCEPT ![d].ended = TRUE]
  /\ UNCHANGED <<call, calls, waits, bad>>

\* A Do that knows its result. Only a Do in a call has a wait to remove.
Leaves(d) == IF do[d].by = 0 THEN Gone ELSE [do[d] EXCEPT !.pc = "unwait"]

\* Do receives from call.done. r says if it returns the result of the call, or
\* that its own context has ended.
Take(d, r) ==
  LET c == do[d].on IN
  /\ do[d].pc \in {"wait", "waitEnd"}
  /\ call[c].fn = "ended" \/ (Mistake = "takeEarly" /\ call[c].fn = "report")
  /\ r = IF do[d].pc = "waitEnd" /\ call[c].echo THEN "left" ELSE "result"
  /\ bad' = IF r = "result" /\ (call[c].fn # "ended" \/ call[c].key # do[d].key \/ call[c].echo)
            THEN "a result that is none" ELSE bad
  /\ Set([do EXCEPT ![d] = Leaves(d)], call)
  /\ UNCHANGED <<calls, waits>>

\* leave, up to the unlock. Do looks at call.done once more before it, but the
\* call can end after that look. So the model allows Leave at any time.
Leave(d) ==
  LET c == do[d].on
      last == call[c].callers = 1 \/ Mistake = "anyLeaverCancels" IN
  /\ do[d].pc = "wait"
  /\ Ended(d) \/ (SilentEnds /\ (do[d].by = 0 \/ Deadlines))
  /\ calls' = IF \/ last /\ calls[do[d].key] = c /\ Mistake # "keepOnLeave"
                 \/ last /\ Mistake = "leaveForgetsAny"
              THEN [calls EXCEPT ![do[d].key] = 0] ELSE calls
  /\ Set([do EXCEPT ![d] = IF last THEN [do[d] EXCEPT !.pc = "cancel"] ELSE Leaves(d)],
         [call EXCEPT ![c].callers = @ - 1])
  /\ UNCHANGED <<waits, bad>>

\* leave, when the last caller cancels the call.
Cancel(d) ==
  /\ do[d].pc = "cancel"
  /\ Set([do EXCEPT ![d] = IF Mistake = "noWait" THEN Leaves(d) ELSE [do[d] EXCEPT !.pc = "waitEnd"]],
         [call EXCEPT ![do[d].on].canceled = Mistake # "noCancel"])
  /\ UNCHANGED <<calls, waits, bad>>

\* unwait, and the return of a Do in a call.
Return(d) ==
  /\ do[d].pc = "unwait"
  /\ waits' = IF Mistake = "noUnwait" THEN waits
              ELSE [waits EXCEPT ![do[d].by][do[d].on] = IF @ = 0 THEN 0 ELSE @ - 1]
  /\ Set([do EXCEPT ![d] = Gone], call)
  /\ UNCHANGED <<calls, bad>>

(***************************************************************************)
(* run, the goroutine of a call                                            *)
(***************************************************************************)

\* The function returns, panics or ends its goroutine. echo says if its error
\* only repeats the cancel.
Finish(c, echo) ==
  /\ call[c].fn = "running"
  /\ Orphans \/ \A d \in Dos : do[d].host # c
  /\ echo => call[c].canceled
  /\ call' = [call EXCEPT ![c].fn = "returned", ![c].echo = echo]
  /\ UNCHANGED <<do, calls, waits, bad>>

Without(c) == IF calls[call[c].key] = c \/ (Mistake = "forgetAny" /\ call[c].key \notin NaNs)
              THEN [calls EXCEPT ![call[c].key] = 0] ELSE calls

\* forget. ReportAll runs after it.
Forget(c) ==
  /\ call[c].fn = "returned"
  /\ call' = [call EXCEPT ![c].fn = "report"]
  /\ calls' = IF Mistake = "reportFirst" THEN calls ELSE Without(c)
  /\ UNCHANGED <<do, waits, bad>>

\* ReportAll has returned. The call releases its context and closes call.done.
Close(c) ==
  /\ call[c].fn = "report"
  /\ \A d \in Dos : ~(do[d].host = c /\ do[d].by = 0) \* a Do in Hook.Panicked
  /\ calls' = IF Mistake = "reportFirst" THEN Without(c) ELSE calls
  /\ Set(do, [call EXCEPT ![c].fn = "ended"])
  /\ UNCHANGED <<waits, bad>>

(***************************************************************************)

DoStep(d) ==
  \/ (\E r \in {"result", "left"} : Take(d, r)) \/ Leave(d) \/ Cancel(d) \/ Return(d)
CallStep(c) == Forget(c) \/ Close(c)
Next ==
  \/ \E p \in 0..MaxCalls, k \in Keys : JoinOld(p, k)
  \/ \E p \in 0..MaxCalls, k \in Keys : JoinNew(p, k)
  \/ \E p \in Calls, k \in Keys : Cycle(p, k)
  \/ \E h \in Calls : HookJoinsOld(h)
  \/ \E h \in Calls : HookJoinsNew(h)
  \/ \E d \in Dos : EndCtx(d)
  \/ \E d \in Dos, r \in {"result", "left"} : Take(d, r)
  \/ \E d \in Dos : Leave(d)
  \/ \E d \in Dos : Cancel(d)
  \/ \E d \in Dos : Return(d)
  \/ \E c \in Calls, echo \in BOOLEAN : Finish(c, echo)
  \/ \E c \in Calls : Forget(c)
  \/ \E c \in Calls : Close(c)

Steps == /\ \A d \in Dos : WF_vars(DoStep(d))
         /\ \A c \in Calls : WF_vars(CallStep(c))

\* The functions end.
Spec == /\ Init /\ [][Next]_vars /\ Steps
        /\ \A c \in Calls : WF_vars(\E echo \in BOOLEAN : Finish(c, echo))
\* The functions end only if a cancel tells them to.
SpecStubborn == /\ Init /\ [][Next]_vars /\ Steps
                /\ \A c \in Calls : WF_vars(call[c].canceled /\ \E echo \in BOOLEAN : Finish(c, echo))

TypeOK ==
  /\ do \in [Dos -> [pc : {"new", "wait", "cancel", "waitEnd", "unwait", "returned"},
                     by : 0..MaxCalls, host : 0..MaxCalls, key : 0..MaxKeys, on : 0..MaxCalls,
                     ended : BOOLEAN]]
  /\ call \in [Calls -> [fn : {"none", "running", "returned", "report", "ended"}, key : 0..MaxKeys,
                         callers : 0..MaxDos, canceled : BOOLEAN, echo : BOOLEAN, asks : 0..MaxAsks]]
  /\ calls \in [Keys -> 0..MaxCalls]
  /\ waits \in [Calls -> [Calls -> 0..MaxDos]]

\* A key has at most one call that a new caller can join. A call that runs and
\* has callers is that call.
OneCallPerKey ==
  \A c \in Calls : call[c].fn = "running" /\ call[c].callers > 0 /\ call[c].key \notin NaNs
                   => calls[call[c].key] = c
\* Nobody joins a call that is canceled or has reported its end.
JoinableIsAlive ==
  \A k \in Keys : LET c == calls[k] IN
    c # 0 => call[c].fn \in {"running", "returned"} /\ ~call[c].canceled /\ call[c].callers > 0
\* A caller that still waits never sees the cancel of another caller.
CancelIsPrivate == \A d \in Dos : do[d].pc = "wait" => ~call[do[d].on].canceled
\* Owned goroutines: somebody waits for each call.
CallHasOwner ==
  \A c \in Calls : call[c].fn \in {"running", "returned", "report"}
                   => \E d \in Dos : do[d].on = c /\ do[d].pc \in {"wait", "cancel", "waitEnd"}
\* No call waits for itself, directly or through others.
NoBlockedCycle ==
  LET edges == {<<do[d].by, do[d].on>> : d \in {x \in Dos :
                  do[x].by # 0 /\ do[x].pc \in {"wait", "cancel", "waitEnd"}}}
  IN \A e \in edges : ~Reaches(e[2], e[1], edges)
CycleIsReal == bad # "a cycle that is none"
ResultIsOwn == bad # "a result that is none"

Over(d) == do[d].pc \in {"new", "returned"}
\* Each Do returns, if the functions end.
DoReturns == \A d \in Dos : ~Over(d) ~> Over(d)
\* A Do whose context has ended returns, if a canceled function ends.
LeaverReturns == \A d \in Dos : (~Over(d) /\ Ended(d)) ~> Over(d)
=============================================================================
