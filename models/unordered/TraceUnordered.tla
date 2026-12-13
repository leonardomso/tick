----------------------------- MODULE TraceUnordered -----------------------------
\* Unordered.tla along one real run. The scheduler records steps too.
\* The test writes the module Log. It holds the steps that the run recorded, so
\* that everystate tries no recorded step in another place.
EXTENDS Integers, Sequences, Log

CONSTANTS MaxItems, Limits, Blocks, Break
VARIABLES limit, parent, cause, items, given, call, reader, read, shown, reported, first, before
VARIABLES place, ring, out, taken, pushed, closed, cut, failed, refused, lock
VARIABLES prod, roomTok, end, rd, got, watch, readyTok, workers, waking, coming, looking, idle, woken
VARIABLE step \* how many steps of Log are done

M == INSTANCE Unordered
vars == <<limit, parent, cause, items, given, call, reader, read, shown, reported, first, before,
          place, ring, out, taken, pushed, closed, cut, failed, refused, lock,
          prod, roomTok, end, rd, got, watch, readyTok, workers, waking, coming, looking, idle, woken, step>>

At(name) == step < Len(Log) /\ Log[step + 1][1] = name /\ step' = step + 1
Arg(k)   == Log[step + 1][k]

Cancel == At("Cancel") /\ M!Cancel
Give == At("Give") /\ M!Give
ItemsEnd == At("ItemsEnd") /\ M!ItemsEnd(Arg(2))
Begin == At("Begin") /\ M!Begin(Arg(2))
End == At("End") /\ M!End(Arg(2), Arg(3))
\* The run says which result it got.
Body == At("Body") /\ M!Body /\ (shown[1] # "none" \/ got = Arg(2))
More == At("More") /\ M!More
Leave == At("Leave") /\ M!Leave
Return == At("Return") /\ M!Return
Ask == At("Ask") /\ M!Ask
Stop == At("Stop") /\ M!Stop
Drop == At("Drop") /\ M!Drop
WaitRoom == At("WaitRoom") /\ M!WaitRoom
Push == At("Push") /\ M!Push
Close == At("Close") /\ M!Close
Take == At("Take") /\ \E from \in {"coming", "looking", "woken"} : M!From(from) /\ M!Take(from, Arg(2))
NoItem == At("NoItem") /\ \E from \in {"coming", "looking", "woken"} : M!From(from) /\ M!NoItem(from)
Store == At("Store") /\ M!Store(Arg(2))
Got == At("Got") /\ M!Got(Arg(2))
GotEnd == At("GotEnd") /\ M!GotEnd
Sleep == At("Sleep") /\ M!Sleep
Show == At("Show") /\ M!Show
Complete == At("Complete") /\ M!Complete

\* The steps that the run does not record.
Hidden ==
  /\ UNCHANGED step
  /\ \/ M!ParentEnds \/ M!Propagate \/ M!HasRoom \/ M!SkipRoom \/ M!WakeRoom \/ M!MayAsk \/ M!ContextAlive
     \/ M!NoteEnd \/ M!NotSpawned \/ M!Refuse \/ M!Wake \/ M!CancelLeft
     \/ \E i \in M!Index : M!Admit(i) \/ M!RefuseRun(i) \/ M!NoteCall(i)

Next == Hidden \/ Cancel \/ Give \/ ItemsEnd \/ Begin \/ End \/ Body \/ More \/ Leave \/ Return \/ Ask \/ Stop \/ Drop \/ WaitRoom \/ Push \/ Close \/ Take \/ NoItem \/ Store \/ Got \/ GotEnd \/ Sleep \/ Show \/ Complete
Spec == step = 0 /\ M!Init /\ [][Next]_vars
=============================================================================
