--------------------------------- MODULE View ---------------------------------
\* What users of tick.Stream see, with no word about how it is scheduled.
\* A new scheduler must still do only the steps of this module.
\* Stream.tla checks that for the scheduler of today. TestStreamConforms checks
\* it for real runs, with steps that only the functions of the user record.
EXTENDS Integers, FiniteSets

CONSTANTS
  MaxItems, \* items gives at most this many
  Limits    \* the limits to check

VARIABLES
  limit,
  parent,   \* the context of the caller: alive, asked (cancel was called), ended
  cause,    \* why the context that f gets has ended: <<kind, item>>
  items,    \* the sequence: idle, asked, yielding, stopped (yield was false), or its end
  given,    \* how many items it gave
  call,     \* f, for each item
  noted,    \* the failures that tick knows about
  reader,   \* waiting, got (a result, not yet in the body), body, leaving, returned
  read,     \* how many results the reader got
  shown,    \* the error that the reader got: <<kind, item>>
  reported  \* the panics that went to the hook

view == <<limit, parent, cause, items, given, call, noted, reader, read, shown, reported>>

Index     == 0..(MaxItems - 1)
None      == <<"none", 0>>
Working   == {"queued", "running"}
Cut       == {"cut", "refused"}
CallOver  == {"ok", "fail", "panic"} \cup Cut
ItemsOver == {"ended", "panicked", "exited"}
Kinds     == {"none", "fail", "panic", "cancel", "parent", "left"}

\* The index of the next call. An error of items itself has this index too.
Issued == Cardinality({i \in Index : call[i] \notin {"none", "dropped"}})
Panics == {i \in Index : call[i] = "panic"} \cup (IF items = "panicked" THEN {Issued} ELSE {})
Unread == {i \in Index : i >= read /\ call[i] \in Working \cup CallOver}
\* tick may stop the input only for one of these.
Reason == cause # None \/ noted # {}

Init ==
  /\ limit \in Limits
  /\ parent = "alive" /\ cause = None
  /\ items = "idle" /\ given = 0
  /\ call = [i \in Index |-> "none"] /\ noted = {}
  /\ reader = "waiting" /\ read = 0 /\ shown = None /\ reported = {}

----------------------------------------------------------------------------
\* Contexts

\* The user calls cancel. The context ends some time after that.
Cancel ==
  /\ parent = "alive" /\ parent' = "asked"
  /\ UNCHANGED <<limit, cause, items, given, call, noted, reader, read, shown, reported>>

ParentEnds ==
  /\ parent = "asked" /\ parent' = "ended"
  /\ UNCHANGED <<limit, cause, items, given, call, noted, reader, read, shown, reported>>

\* The calls are canceled with their parent, or when the reader leaves.
EndCalls ==
  /\ cause = None
  /\ \/ parent = "ended" /\ cause' = <<"parent", 0>>
     \/ reader = "leaving" /\ cause' = <<"left", 0>>
  /\ UNCHANGED <<limit, parent, items, given, call, noted, reader, read, shown, reported>>

\* tick learns of a failure. A panic cancels the calls in the same step.
Note ==
  \E i \in 0..MaxItems :
    /\ i \notin noted
    /\ \/ i \in Index /\ call[i] \in {"fail", "panic"}
       \/ i = Issued /\ items \in {"panicked", "exited"}
    /\ noted' = noted \cup {i}
    /\ cause' = IF i \in Panics /\ cause = None THEN <<"panic", i>> ELSE cause
    /\ UNCHANGED <<limit, parent, items, given, call, reader, read, shown, reported>>

----------------------------------------------------------------------------
\* The sequence

\* items runs until its next item. This needs a place for one more result, or an
\* ended parent: only items knows if there was more work to cut.
Ask ==
  /\ items = "idle" \/ (items = "yielding" /\ call[given - 1] \notin {"none", "dropped"})
  /\ given - read < limit \/ parent = "ended"
  /\ items' = "asked"
  /\ UNCHANGED <<limit, parent, cause, given, call, noted, reader, read, shown, reported>>

Give ==
  /\ items = "asked" /\ given < MaxItems
  /\ items' = "yielding" /\ given' = given + 1
  /\ UNCHANGED <<limit, parent, cause, call, noted, reader, read, shown, reported>>

Accept ==
  /\ items = "yielding" /\ call[given - 1] = "none"
  /\ noted = {} /\ given - read <= limit
  /\ call' = [call EXCEPT ![given - 1] = "queued"]
  /\ UNCHANGED <<limit, parent, cause, items, given, noted, reader, read, shown, reported>>

\* yield returns false: the item is not used.
Drop ==
  /\ items = "yielding" /\ call[given - 1] = "none" /\ Reason
  /\ call' = [call EXCEPT ![given - 1] = "dropped"]
  /\ items' = "stopped"
  /\ UNCHANGED <<limit, parent, cause, given, noted, reader, read, shown, reported>>

\* yield returns false: the item is used, but it is the last one.
Stop ==
  /\ items = "yielding" /\ call[given - 1] \notin {"none", "dropped"} /\ Reason
  /\ items' = "stopped"
  /\ UNCHANGED <<limit, parent, cause, given, call, noted, reader, read, shown, reported>>

\* items returns, panics, or calls runtime.Goexit.
ItemsEnd(how) ==
  /\ items \in {"asked", "stopped"}
  /\ items' = how
  /\ UNCHANGED <<limit, parent, cause, given, call, noted, reader, read, shown, reported>>

----------------------------------------------------------------------------
\* The calls of f

Begin(i) ==
  /\ call[i] = "queued"
  /\ Cardinality({j \in Index : call[j] = "running"}) < limit
  /\ call' = [call EXCEPT ![i] = "running"]
  /\ UNCHANGED <<limit, parent, cause, items, given, noted, reader, read, shown, reported>>

Refuse(i) ==
  /\ call[i] = "queued" /\ cause # None
  /\ call' = [call EXCEPT ![i] = "refused"]
  /\ UNCHANGED <<limit, parent, cause, items, given, noted, reader, read, shown, reported>>

\* A call can ignore the cancel. "cut" is an error that only repeats it. Without
\* a cancel it is a "fail", also if it matches context.Canceled. A
\* runtime.Goexit is a "fail" too.
End(i, how) ==
  /\ call[i] = "running"
  /\ how = "cut" => cause # None
  /\ call' = [call EXCEPT ![i] = how]
  /\ UNCHANGED <<limit, parent, cause, items, given, noted, reader, read, shown, reported>>

----------------------------------------------------------------------------
\* The reader

Deliver ==
  /\ reader = "waiting" /\ read < given /\ call[read] = "ok"
  /\ read' = read + 1 /\ reader' = "got"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, noted, shown, reported>>

\* The only error that the reader may get now.
Due ==
  CASE read < given /\ call[read] \in {"fail", "panic"} /\ read \in noted -> <<call[read], read>>
    [] read < given /\ call[read] \in Cut -> IF cause[1] = "panic" THEN cause ELSE <<"cancel", read>>
    [] read = Issued /\ read \in noted /\ items = "panicked" -> <<"panic", read>>
    [] read = Issued /\ read \in noted /\ items = "exited" -> <<"fail", read>>
    [] read < given /\ items = "ended" /\ call[read] = "dropped" /\ parent = "ended" -> <<"cancel", read>>
    [] OTHER -> None

Show ==
  /\ reader = "waiting" /\ Due # None
  /\ shown' = Due /\ reader' = "got"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, noted, read, reported>>

\* The end of the stream, without an error.
Complete ==
  /\ reader = "waiting" /\ items = "ended" /\ read = given
  /\ reader' = "leaving"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, noted, read, shown, reported>>

Body ==
  /\ reader = "got" /\ reader' = "body"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, noted, read, shown, reported>>

More ==
  /\ reader = "body" /\ shown = None /\ reader' = "waiting"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, noted, read, shown, reported>>

\* break, a panic or runtime.Goexit in the body, or the end after an error.
Leave ==
  /\ reader = "body" /\ reader' = "leaving"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, noted, read, shown, reported>>

Unseen == IF shown[1] = "panic" THEN Panics \ {shown[2]} ELSE Panics

Return ==
  /\ reader = "leaving" /\ items \in ItemsOver
  /\ \A i \in Index : call[i] \notin Working
  /\ reader' = "returned" /\ reported' = Unseen
  /\ UNCHANGED <<limit, parent, cause, items, given, call, noted, read, shown>>

Next ==
  \/ Cancel \/ ParentEnds \/ EndCalls \/ Note
  \/ Ask \/ Give \/ Accept \/ Drop \/ Stop
  \/ \E how \in ItemsOver : ItemsEnd(how)
  \/ \E i \in Index : Begin(i) \/ Refuse(i) \/ \E how \in {"ok", "fail", "panic", "cut"} : End(i, how)
  \/ Deliver \/ Show \/ Complete \/ Body \/ More \/ Leave \/ Return

Spec == Init /\ [][Next]_view

----------------------------------------------------------------------------
\* The promises. They use only the state, and not the steps above, so that a
\* mistake in a step cannot hide a mistake in a promise.

TypeOK ==
  /\ parent \in {"alive", "asked", "ended"}
  /\ cause[1] \in Kinds /\ cause[2] \in 0..MaxItems
  /\ shown[1] \in Kinds /\ shown[2] \in 0..MaxItems
  /\ items \in {"idle", "asked", "yielding", "stopped"} \cup ItemsOver
  /\ given \in 0..MaxItems /\ read \in 0..given
  /\ \A i \in Index : call[i] \in {"none", "dropped"} \cup Working \cup CallOver
  /\ noted \subseteq 0..MaxItems /\ reported \subseteq 0..MaxItems
  /\ reader \in {"waiting", "got", "body", "leaving", "returned"}

InOrder        == \A i \in Index : i < read => call[i] = "ok"
RunningBounded == Cardinality({i \in Index : call[i] = "running"}) <= limit
UnreadBounded  == Cardinality(Unread) <= limit

\* The reader gets the first failure in item order. A panic can stand in for an
\* earlier call that it cut.
FirstFailure ==
  /\ shown[1] \in {"fail", "cancel"} => shown[2] = read
  /\ shown[1] = "fail" => (read < given /\ call[read] = "fail") \/ items = "exited"
  /\ shown[1] = "panic" => shown[2] \in Panics /\ (shown[2] = read \/ call[read] \in Cut)

EarlierEnded      == shown # None => \A i \in Index : i <= shown[2] /\ i <= read => call[i] \notin Working
NothingAfterError == [][shown # None => shown' = shown /\ read' = read /\ reader' # "waiting"]_view

NothingRunsAfter  == reader = "returned" => items \in ItemsOver /\ \A i \in Index : call[i] \notin Working

\* A cancel is an error only if it cut work, and then it always is.
CompleteHasNoError == shown[1] = "cancel" => parent = "ended" /\ call[read] \in Cut \cup {"dropped"}
CutIsShown         == [][reader = "waiting" /\ reader' = "leaving" => items = "ended" /\ read = given]_view

PanicCancels     == noted \cap Panics # {} => cause # None
OnlyPanicCancels ==
  /\ cause[1] \in {"none", "panic", "parent", "left"}
  /\ cause[1] = "panic" => cause[2] \in Panics
  /\ cause[1] = "parent" => parent = "ended"
  /\ cause[1] = "left" => reader \in {"leaving", "returned"}

NoStartAfterFailure == [][noted # {} => \A i \in Index : call[i] = "none" => call'[i] # "queued"]_view

PanicsSeen ==
  reader = "returned" => reported = (IF shown[1] = "panic" THEN Panics \ {shown[2]} ELSE Panics)

\* The result that is next goes to the reader, also while items blocks.
ReadyIsGiven == \A i \in Index : (reader = "waiting" /\ read = i /\ call[i] = "ok") ~> (read > i)
RangeEnds    == <>(reader = "returned")
=============================================================================
