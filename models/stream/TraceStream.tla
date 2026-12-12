------------------------------- MODULE TraceStream -------------------------------
\* Stream.tla along one real run. The scheduler records steps too.
\* The test writes the module Log. It holds the steps that the run recorded, so
\* that everystate tries no recorded step in another place.
EXTENDS Integers, Sequences, Log

CONSTANTS MaxItems, Limits, Blocks, Break
VARIABLES limit, parent, cause, items, given, call, noted, reader, read, shown, reported, tokens, queue, closed, prod, end, task, rd, cur
VARIABLE step \* how many steps of Log are done

M == INSTANCE Stream
vars == <<limit, parent, cause, items, given, call, noted, reader, read, shown, reported, tokens, queue, closed, prod, end, task, rd, cur, step>>

At(name) == step < Len(Log) /\ Log[step + 1][1] = name /\ step' = step + 1
Arg(k)   == Log[step + 1][k]

Cancel == At("Cancel") /\ M!Cancel
Give == At("Give") /\ M!Give
ItemsEnd == At("ItemsEnd") /\ M!ItemsEnd(Arg(2))
Begin == At("Begin") /\ M!Begin(Arg(2))
End == At("End") /\ M!End(Arg(2), Arg(3))
Body == At("Body") /\ M!Body
More == At("More") /\ M!More
Leave == At("Leave") /\ M!Leave
Return == At("Return") /\ M!Return
TakeToken == At("TakeToken") /\ M!TakeToken
SkipToken == At("SkipToken") /\ M!SkipToken
Ask == At("Ask") /\ M!Ask
Stop == At("Stop") /\ M!Stop
Drop == At("Drop") /\ M!Drop
Push == At("Push") /\ M!Push
Close == At("Close") /\ M!Close
Pop == At("Pop") /\ M!Pop
Release == At("Release") /\ M!Release
Show == At("Show") /\ M!Show
Complete == At("Complete") /\ M!Complete

\* The steps that the run does not record.
Hidden ==
  /\ UNCHANGED step
  /\ \/ M!ParentEnds \/ M!Propagate \/ M!NoFailure \/ M!MayAsk \/ M!ContextAlive \/ M!Accept \/ M!Hand \/ M!RefuseStart \/ M!NoteEnd \/ M!PopEnd \/ M!CancelLeft
     \/ \E i \in M!Index : M!Admit(i) \/ M!RefuseRun(i) \/ M!Note(i) \/ M!Finish(i)

Next == Hidden \/ Cancel \/ Give \/ ItemsEnd \/ Begin \/ End \/ Body \/ More \/ Leave \/ Return \/ TakeToken \/ SkipToken \/ Ask \/ Stop \/ Drop \/ Push \/ Close \/ Pop \/ Release \/ Show \/ Complete
Spec == step = 0 /\ M!Init /\ [][Next]_vars
=============================================================================
