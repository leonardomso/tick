-------------------------------- MODULE TraceView --------------------------------
\* View.tla along one real run. Only the functions of the user record steps.
\* The test writes the module Log. It holds the steps that the run recorded, so
\* that everystate tries no recorded step in another place.
EXTENDS Integers, Sequences, Log

CONSTANTS MaxItems, Limits
VARIABLES limit, parent, cause, items, given, call, noted, reader, read, shown, reported
VARIABLE step \* how many steps of Log are done

M == INSTANCE View
vars == <<limit, parent, cause, items, given, call, noted, reader, read, shown, reported, step>>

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
Ask == At("Ask") /\ M!Ask
\* The user sees only that yield returned false.
Stop == At("Stop") /\ (M!Stop \/ M!Drop)

\* The steps that the run does not record.
Hidden ==
  /\ UNCHANGED step
  /\ \/ M!ParentEnds \/ M!EndCalls \/ M!Note \/ M!Accept \/ M!Deliver \/ M!Show \/ M!Complete
     \/ \E i \in M!Index : M!Refuse(i)

Next == Hidden \/ Cancel \/ Give \/ ItemsEnd \/ Begin \/ End \/ Body \/ More \/ Leave \/ Return \/ Ask \/ Stop
Spec == step = 0 /\ M!Init /\ [][Next]_vars
=============================================================================
