-------------------------------- MODULE Stream --------------------------------
\* The scheduler of internal/stream, on a group of internal/group. View.tla says
\* what users see. Each step here must be a step of View, or change nothing in it.
\*
\* Checked with everystate 0.4.10, with every promise below:
\*
\*   items  limits   states found
\*   3      1, 2     126,921 (Stream.cfg, and StreamBlocks.cfg, in which items may block)
\*   4      1, 2, 3  1,989,376 (LargeStream.cfg, and again with Blocks = TRUE)
\*   5      1        22,723
\*   5      2        280,084
\*   5      3        3,029,583
\*   5      4        27,399,675, without ReadyIsGiven and RangeEnds
\*
\* Larger sizes ran with -simulate num=20000 -depth 500 -config Stream.simulate:
\* 8 items, limits 1 to 5, seeds 1 to 20, 2.6 million states for each seed. That
\* covers only random runs, and not ReadyIsGiven and RangeEnds.
EXTENDS Integers, FiniteSets, Sequences

CONSTANTS
  MaxItems, \* items gives at most this many
  Limits,   \* the limits to check
  Blocks,   \* TRUE: items may block for ever
  Break     \* the mistakes to make on purpose, or {}

\* View.tla explains these.
VARIABLES limit, parent, cause, items, given, call, noted, reader, read, shown, reported

VARIABLES
  tokens, \* len(stream.room)
  queue,  \* stream.queue: the tasks that the reader has not popped
  closed, \* stream.queue.closed
  prod,   \* where produce is
  end,    \* stream.end
  task,   \* none, handed (to a worker), admitted (it will call f), done (finished)
  rd,     \* where next is
  cur     \* the task that next popped

view  == <<limit, parent, cause, items, given, call, noted, reader, read, shown, reported>>
sched == <<tokens, queue, closed, prod, end, task, rd, cur>>
vars  == <<view, sched>>

V == INSTANCE View
Index == V!Index
None  == V!None

Init ==
  /\ V!Init
  /\ tokens = 0 /\ queue = <<>> /\ closed = FALSE
  /\ prod = "want" /\ end = None
  /\ task = [i \in Index |-> "none"]
  /\ rd = "pop" /\ cur = 0

----------------------------------------------------------------------------
\* The context of the caller, and the one of the group

Cancel ==
  /\ parent = "alive" /\ parent' = "asked"
  /\ UNCHANGED <<limit, cause, items, given, call, noted, reader, read, shown, reported, sched>>

ParentEnds ==
  /\ parent = "asked" /\ parent' = "ended"
  /\ UNCHANGED <<limit, cause, items, given, call, noted, reader, read, shown, reported, sched>>

\* The end of a context reaches its children a moment later.
Propagate ==
  /\ parent = "ended" /\ cause = None /\ cause' = <<"parent", 0>>
  /\ UNCHANGED <<limit, parent, items, given, call, noted, reader, read, shown, reported, sched>>

\* Group.Fail, under its lock. kind is "fail" or "panic".
Record(i, kind) ==
  /\ noted' = noted \cup {i}
  /\ cause' = IF cause = None /\ ((kind = "panic" /\ "panic" \notin Break) \/ "cancel" \in Break)
              THEN <<"panic", i>> ELSE cause

----------------------------------------------------------------------------
\* stream.produce

\* wantsItem: the select.
TakeToken ==
  /\ prod = "want"
  /\ tokens < limit \/ "room" \in Break
  /\ tokens' = tokens + 1 /\ prod' = "wanted"
  /\ UNCHANGED <<view, queue, closed, end, task, rd, cur>>

SkipToken ==
  /\ prod = "want" /\ cause # None
  /\ prod' = "wanted"
  /\ UNCHANGED <<view, tokens, queue, closed, end, task, rd, cur>>

\* wantsItem: HasFailed is false.
NoFailure ==
  /\ prod = "wanted" /\ noted = {} /\ prod' = "wanted2"
  /\ UNCHANGED <<view, tokens, queue, closed, end, task, rd, cur>>

\* wantsItem: the context is alive, or its end may have cut more items.
MayAsk ==
  /\ prod = "wanted2"
  /\ cause = None \/ parent = "ended"
  /\ ~("complete" \in Break /\ parent = "ended")
  /\ prod' = "ask"
  /\ UNCHANGED <<view, tokens, queue, closed, end, task, rd, cur>>

\* wantsItem returns true, and the loop runs items.
Ask ==
  /\ prod = "ask"
  /\ items' = "asked" /\ prod' = "items"
  /\ UNCHANGED <<limit, parent, cause, given, call, noted, reader, read, shown, reported>>
  /\ UNCHANGED <<tokens, queue, closed, end, task, rd, cur>>

\* wantsItem returns false.
Stop ==
  /\ \/ prod = "wanted" /\ noted # {} /\ UNCHANGED end
     \/ prod = "wanted2" /\ cause # None /\ parent # "ended" /\ UNCHANGED end
     \/ "complete" \in Break /\ prod = "wanted2" /\ parent = "ended" /\ end' = <<"cancel", V!Issued>>
  /\ items' = "stopped" /\ prod' = "items"
  /\ UNCHANGED <<limit, parent, cause, given, call, noted, reader, read, shown, reported>>
  /\ UNCHANGED <<tokens, queue, closed, task, rd, cur>>

\* The user: items yields an item.
Give ==
  /\ prod = "items" /\ items = "asked" /\ given < MaxItems
  /\ items' = "yielding" /\ given' = given + 1 /\ prod' = "got"
  /\ UNCHANGED <<limit, parent, cause, call, noted, reader, read, shown, reported>>
  /\ UNCHANGED <<tokens, queue, closed, end, task, rd, cur>>

\* The loop breaks, because the context of the group has ended, or something failed.
Drop ==
  /\ \/ /\ prod = "got" /\ cause # None
        /\ end' = IF parent = "ended" /\ "silent" \notin Break THEN <<"cancel", given - 1>> ELSE None
     \/ prod = "got2" /\ noted # {} /\ "late" \notin Break /\ UNCHANGED end
  /\ call' = [call EXCEPT ![given - 1] = "dropped"]
  /\ items' = "stopped" /\ prod' = "items"
  /\ UNCHANGED <<limit, parent, cause, given, noted, reader, read, shown, reported>>
  /\ UNCHANGED <<tokens, queue, closed, task, rd, cur>>

ContextAlive ==
  /\ prod = "got" /\ cause = None /\ prod' = "got2"
  /\ UNCHANGED <<view, tokens, queue, closed, end, task, rd, cur>>

\* HasFailed is false, so the item will have a task.
Accept ==
  /\ prod = "got2"
  /\ noted = {} \/ "late" \in Break
  /\ call' = [call EXCEPT ![given - 1] = "queued"]
  /\ prod' = "start"
  /\ UNCHANGED <<limit, parent, cause, items, given, noted, reader, read, shown, reported>>
  /\ UNCHANGED <<tokens, queue, closed, end, task, rd, cur>>

\* group.Start: a worker takes the task.
Hand ==
  /\ prod = "start"
  /\ Cardinality({i \in Index : task[i] \in {"handed", "admitted"}}) < limit \/ "slots" \in Break
  /\ task' = [task EXCEPT ![given - 1] = "handed"] /\ prod' = "push"
  /\ UNCHANGED <<view, tokens, queue, closed, end, rd, cur>>

\* group.Start: the context ended first.
RefuseStart ==
  /\ prod = "start" /\ cause # None
  /\ call' = [call EXCEPT ![given - 1] = "refused"]
  /\ task' = [task EXCEPT ![given - 1] = "done"] /\ prod' = "push"
  /\ UNCHANGED <<limit, parent, cause, items, given, noted, reader, read, shown, reported>>
  /\ UNCHANGED <<tokens, queue, closed, end, rd, cur>>

Push ==
  /\ prod = "push"
  /\ queue' = Append(queue, given - 1) /\ prod' = "want"
  /\ UNCHANGED <<view, tokens, closed, end, task, rd, cur>>

\* The user: items returns, panics, or calls runtime.Goexit.
ItemsEnd(how) ==
  /\ prod = "items" /\ items \in {"asked", "stopped"}
  /\ items' = how /\ prod' = "returned"
  /\ end' = CASE how = "ended" -> end
              [] how = "panicked" -> <<"panic", V!Issued>>
              [] how = "exited" -> <<"fail", V!Issued>>
  /\ UNCHANGED <<limit, parent, cause, given, call, noted, reader, read, shown, reported>>
  /\ UNCHANGED <<tokens, queue, closed, task, rd, cur>>

\* Group.Fail for stream.end. A cancel is not a failure of its own.
NoteEnd ==
  /\ prod = "returned" /\ prod' = "close"
  /\ IF end[1] \in {"panic", "fail"} THEN Record(end[2], end[1]) ELSE UNCHANGED <<noted, cause>>
  /\ UNCHANGED <<limit, parent, items, given, call, reader, read, shown, reported>>
  /\ UNCHANGED <<tokens, queue, closed, end, task, rd, cur>>

\* fifo.close, and then Group.Leave.
Close ==
  /\ prod = "close"
  /\ closed' = TRUE /\ prod' = "done"
  /\ UNCHANGED <<view, tokens, queue, end, task, rd, cur>>

----------------------------------------------------------------------------
\* groupTask.run, on a worker

\* The context has not ended. It still can before f runs.
Admit(i) ==
  /\ task[i] = "handed" /\ cause = None
  /\ task' = [task EXCEPT ![i] = "admitted"]
  /\ UNCHANGED <<view, tokens, queue, closed, prod, end, rd, cur>>

RefuseRun(i) ==
  /\ task[i] = "handed" /\ cause # None
  /\ call' = [call EXCEPT ![i] = "refused"] /\ task' = [task EXCEPT ![i] = "done"]
  /\ UNCHANGED <<limit, parent, cause, items, given, noted, reader, read, shown, reported>>
  /\ UNCHANGED <<tokens, queue, closed, prod, end, rd, cur>>

\* The user: f begins, and ends. Only a canceled call can return "cut".
Begin(i) ==
  /\ task[i] = "admitted" /\ call[i] = "queued"
  /\ call' = [call EXCEPT ![i] = "running"]
  /\ UNCHANGED <<limit, parent, cause, items, given, noted, reader, read, shown, reported, sched>>

End(i, how) ==
  /\ call[i] = "running"
  /\ how = "cut" => cause # None
  /\ call' = [call EXCEPT ![i] = how]
  /\ UNCHANGED <<limit, parent, cause, items, given, noted, reader, read, shown, reported, sched>>

\* settle: Group.Fail, and then core.Finish.
Note(i) ==
  /\ task[i] = "admitted" \/ ("finish" \in Break /\ task[i] = "done")
  /\ i \notin noted /\ call[i] \in {"fail", "panic"}
  /\ Record(i, call[i])
  /\ UNCHANGED <<limit, parent, items, given, call, reader, read, shown, reported, sched>>

Finish(i) ==
  /\ task[i] = "admitted"
  /\ call[i] \in {"ok", "cut"} \/ (call[i] \in {"fail", "panic"} /\ (i \in noted \/ "finish" \in Break))
  /\ task' = [task EXCEPT ![i] = "done"]
  /\ UNCHANGED <<view, tokens, queue, closed, prod, end, rd, cur>>

----------------------------------------------------------------------------
\* The range: stream.next, the body of the loop, and stream.leave

Without(q, i) == SelectSeq(q, LAMBDA j : j # i)

Pop ==
  /\ rd = "pop" /\ reader = "waiting" /\ queue # <<>>
  /\ "ahead" \in Break => Len(queue) > 1 \/ closed
  /\ \/ cur' = Head(queue) /\ queue' = Tail(queue)
     \/ /\ "order" \in Break
        /\ \E i \in Index : i \in {queue[k] : k \in DOMAIN queue} /\ task[i] = "done"
                            /\ cur' = i /\ queue' = Without(queue, i)
  /\ rd' = "wait"
  /\ UNCHANGED <<view, tokens, closed, prod, end, task>>

PopEnd ==
  /\ rd = "pop" /\ reader = "waiting" /\ queue = <<>> /\ closed
  /\ rd' = "end"
  /\ UNCHANGED <<view, tokens, queue, closed, prod, end, task, cur>>

\* The task is done. The reader gives its token back.
Release ==
  /\ rd = "wait" /\ task[cur] = "done" /\ tokens > 0
  /\ tokens' = tokens - 1
  /\ IF call[cur] = "ok"
     THEN read' = read + 1 /\ reader' = "got" /\ rd' = "pop"
     ELSE rd' = "show" /\ UNCHANGED <<read, reader>>
  /\ UNCHANGED <<limit, parent, cause, items, given, call, noted, shown, reported>>
  /\ UNCHANGED <<queue, closed, prod, end, task, cur>>

\* The error of a task, or stream.end. An error that only repeats the end of the
\* context becomes the panic or the cancel behind it.
Show ==
  /\ \/ /\ rd = "show"
        /\ shown' = IF call[cur] \in {"fail", "panic"} THEN <<call[cur], cur>>
                    ELSE IF cause[1] = "panic" THEN cause ELSE <<"cancel", cur>>
     \/ /\ rd = "end" /\ end # None
        /\ shown' = IF end[1] = "cancel" /\ cause[1] = "panic" THEN cause ELSE end
     \/ /\ "eager" \in Break /\ rd = "wait"
        /\ \E i \in noted \cap Index : shown' = <<call[i], i>>
  /\ reader' = "got" /\ rd' = "pop"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, noted, read, reported>>
  /\ UNCHANGED <<tokens, queue, closed, prod, end, task, cur>>

Complete ==
  /\ rd = "end" /\ end = None /\ reader = "waiting"
  /\ reader' = "leaving"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, noted, read, shown, reported, sched>>

Body ==
  /\ reader = "got" /\ reader' = "body"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, noted, read, shown, reported, sched>>

More ==
  /\ reader = "body"
  /\ shown = None \/ "more" \in Break
  /\ reader' = "waiting"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, noted, read, shown, reported, sched>>

Leave ==
  /\ reader = "body" /\ reader' = "leaving"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, noted, read, shown, reported, sched>>

\* leave: Group.Cancel.
CancelLeft ==
  /\ reader = "leaving" /\ cause = None /\ "leave" \notin Break
  /\ cause' = <<"left", 0>>
  /\ UNCHANGED <<limit, parent, items, given, call, noted, reader, read, shown, reported, sched>>

\* leave: Group.Finish has waited for the producer and the tasks. Then the hook
\* gets the panics that the reader did not.
Return ==
  /\ reader = "leaving"
  /\ cause # None \/ "leave" \in Break
  /\ \/ prod = "done" /\ \A i \in Index : task[i] \in {"none", "done"}
     \/ "wait" \in Break
  /\ reader' = "returned"
  /\ reported' = IF "report" \in Break THEN {} ELSE V!Unseen
  /\ UNCHANGED <<limit, parent, cause, items, given, call, noted, read, shown, sched>>

----------------------------------------------------------------------------
User ==
  \/ Body \/ More \/ Leave
  \/ \E i \in Index, how \in {"ok", "fail", "panic", "cut"} : End(i, how)

Items == Give \/ \E how \in V!ItemsOver : ItemsEnd(how)

Tick ==
  \/ ParentEnds \/ Propagate
  \/ TakeToken \/ SkipToken \/ NoFailure \/ MayAsk \/ Ask \/ Stop \/ Drop \/ ContextAlive \/ Accept
  \/ Hand \/ RefuseStart \/ Push \/ NoteEnd \/ Close
  \/ \E i \in Index : Admit(i) \/ RefuseRun(i) \/ Begin(i) \/ Note(i) \/ Finish(i)
  \/ Pop \/ PopEnd \/ Release \/ Show \/ Complete \/ CancelLeft \/ Return

\* No step can be undone, so each run is finite. One fairness for all is enough.
Fair == Tick \/ User \/ (~Blocks /\ Items)
Next == Cancel \/ Tick \/ User \/ Items
Spec == Init /\ [][Next]_vars /\ WF_vars(Fair)

\* For -simulate only. Most random runs end after a few steps. This keeps those
\* in which nothing goes wrong before the reader is near the last items.
LongRun ==
  LET far == MaxItems - 4 IN
  /\ read >= far \/ (parent = "alive" /\ reader # "leaving")
  /\ \A i \in Index : i < far => call[i] \notin {"fail", "panic", "cut"}
  /\ items \in V!ItemsOver => given = MaxItems \/ cause # None \/ noted # {}

----------------------------------------------------------------------------
TypeOK ==
  /\ V!TypeOK
  /\ tokens \in 0..(MaxItems + 1) /\ closed \in BOOLEAN /\ Len(queue) <= MaxItems
  /\ \A i \in Index : task[i] \in {"none", "handed", "admitted", "done"}

\* A finished task always has a token, so the reader never blocks on room.
TokenForEachResult == rd = "wait" => tokens > 0

InOrder             == V!InOrder
RunningBounded      == V!RunningBounded
UnreadBounded       == V!UnreadBounded
FirstFailure        == V!FirstFailure
EarlierEnded        == V!EarlierEnded
NothingAfterError   == V!NothingAfterError
NothingRunsAfter    == V!NothingRunsAfter
CompleteHasNoError  == V!CompleteHasNoError
CutIsShown          == V!CutIsShown
PanicCancels        == V!PanicCancels
OnlyPanicCancels    == V!OnlyPanicCancels
NoStartAfterFailure == V!NoStartAfterFailure
PanicsSeen          == V!PanicsSeen
ReadyIsGiven        == V!ReadyIsGiven
RangeEnds           == V!RangeEnds
KeepsView           == V!Spec
=============================================================================
