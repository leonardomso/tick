-------------------------------- MODULE Stream --------------------------------
\* The scheduler of internal/stream, on a queue of internal/item and a group of
\* internal/group. View.tla says what users see. Each step here must be a step of
\* View, or change nothing in it.
\*
\* A step of the queue is what the code does under the lock of the queue.
\*
\* Checked with everystate 0.4.10, with every promise below:
\*
\*   items  limits   states found
\*   3      1, 2     1,268,025   Stream.cfg, and StreamBlocks.cfg, in which items may block
\*   3      3        9,673,419   LargeStreamShort.cfg
\*   4      1, 2     2,182,361   LargeStream.cfg
\*   4      3        28,656,664  LargeStreamThree.cfg, only the invariants
\*
\* Larger sizes run with -simulate and Stream.simulate.
EXTENDS Integers, FiniteSets

CONSTANTS
  MaxItems, \* items gives at most this many
  Limits,   \* the limits to check
  Blocks,   \* TRUE: items may block for ever
  Break     \* the mistakes to make on purpose, or {}

\* View.tla explains these.
VARIABLES limit, parent, cause, items, given, call, noted, reader, read, shown, reported

VARIABLES
  place,   \* Queue.ring: none, queued, taken (by a worker), admitted (it will call f), stores, done
  out,     \* Queue.read
  taken,   \* Queue.taken
  pushed,  \* Queue.pushed
  closed,  \* Queue.closed
  failed,  \* Queue.failed
  refused, \* Queue.refused
  prod,    \* where produce is
  roomTok, \* Queue.room has a token
  end,     \* stream.end
  rd,      \* where the reader is
  watch,   \* the reader sleeps, and the end of the context wakes it too
  readyTok, \* Queue.ready has a token
  workers, \* Queue.workers
  waking,  \* Queue.waking
  coming,  \* workers that were started and have not looked for an item
  looking, \* workers that stored a result, and now look for an item
  idle,    \* workers that wait on Queue.items
  woken    \* workers that got the signal, but do not run yet

view  == <<limit, parent, cause, items, given, call, noted, reader, read, shown, reported>>
ring  == <<place, out, taken, pushed, closed, failed, refused>>
pro   == <<prod, roomTok, end>>
rea   == <<rd, watch, readyTok>>
work  == <<workers, waking, coming, looking, idle, woken>>
sched == <<ring, pro, rea, work>>
vars  == <<view, sched>>

V == INSTANCE View
Index == V!Index
None  == V!None

Init ==
  /\ V!Init
  /\ place = [i \in Index |-> "none"] /\ out = 0 /\ taken = 0 /\ pushed = 0
  /\ closed = FALSE /\ failed = FALSE /\ refused = FALSE
  /\ prod = "want" /\ roomTok = FALSE /\ end = None
  /\ rd = "next" /\ watch = FALSE /\ readyTok = FALSE
  /\ workers = 0 /\ waking = FALSE /\ coming = 0 /\ looking = 0 /\ idle = 0 /\ woken = 0

----------------------------------------------------------------------------
\* Contexts

Cancel == V!Cancel /\ UNCHANGED sched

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

\* The wakes: a token in a channel, if somebody sleeps.
WakeReader(i) ==
  IF rd = "sleep" /\ i = out /\ "deaf" \notin Break THEN readyTok' = TRUE ELSE UNCHANGED readyTok

Num(b) == IF b THEN 1 ELSE 0

\* Queue.wakeWorker, which starts or wakes a worker if more is TRUE. The worker that
\* calls it comes from the state from; the producer has none. stops is TRUE if it then
\* waits for an item.
WakeWorker(more, from, stops) ==
  LET onWay  == waking /\ from \notin {"coming", "woken"}
      asleep == woken - Num(from = "woken")
      signal == more /\ ~onWay /\ idle + asleep > 0
      start  == more /\ ~onWay /\ ~signal /\ (workers < limit \/ "slots" \in Break)
  IN
  /\ waking' = (onWay \/ signal \/ start)
  /\ workers' = workers + Num(start)
  /\ coming' = coming - Num(from = "coming") + Num(start)
  /\ woken' = asleep + Num(signal /\ idle > 0)
  /\ idle' = idle - Num(signal /\ idle > 0) + Num(stops)
  /\ looking' = looking - Num(from = "looking")

----------------------------------------------------------------------------
\* stream.produce

\* Queue.Room: there is a place, and no call has failed. The producer does not call it if
\* Push has left a place, and so it does not see a failure then. An error also frees a
\* place, but not for the producer: it is the last thing that the reader gets.
HasRoom ==
  /\ prod = "want"
  /\ pushed - read < limit \/ (pushed - out < limit /\ ~failed) \/ "room" \in Break
  /\ prod' = "wanted"
  /\ UNCHANGED <<view, ring, roomTok, end, rea, work>>

\* Queue.Room: the context has ended.
SkipRoom ==
  /\ prod = "want" /\ cause # None /\ ~failed
  /\ prod' = "wanted"
  /\ UNCHANGED <<view, ring, roomTok, end, rea, work>>

WaitRoom ==
  /\ prod = "want" /\ pushed - out >= limit /\ ~failed /\ cause = None
  /\ prod' = "sleep"
  /\ UNCHANGED <<view, ring, roomTok, end, rea, work>>

WakeRoom ==
  /\ prod = "sleep"
  /\ \/ roomTok /\ roomTok' = FALSE
     \/ cause # None /\ UNCHANGED roomTok
  /\ prod' = "want"
  /\ UNCHANGED <<view, ring, end, rea, work>>

\* wantsItem: the context is alive, or its end may have cut more items.
MayAsk ==
  /\ prod = "wanted"
  /\ cause = None \/ parent = "ended"
  /\ ~("complete" \in Break /\ parent = "ended")
  /\ prod' = "ask"
  /\ UNCHANGED <<view, ring, roomTok, end, rea, work>>

\* wantsItem returns true, and the loop runs items.
Ask ==
  /\ prod = "ask"
  /\ items' = "asked" /\ prod' = "items"
  /\ UNCHANGED <<limit, parent, cause, given, call, noted, reader, read, shown, reported>>
  /\ UNCHANGED <<ring, roomTok, end, rea, work>>

\* wantsItem returns false.
Stop ==
  /\ \/ prod = "want" /\ failed /\ UNCHANGED end
     \/ prod = "wanted" /\ cause # None /\ parent # "ended" /\ UNCHANGED end
     \/ "complete" \in Break /\ prod = "wanted" /\ parent = "ended" /\ end' = <<"cancel", V!Issued>>
  /\ items' = "stopped" /\ prod' = "items"
  /\ UNCHANGED <<limit, parent, cause, given, call, noted, reader, read, shown, reported>>
  /\ UNCHANGED <<ring, roomTok, rea, work>>

\* The user: items yields an item.
Give ==
  /\ prod = "items" /\ items = "asked" /\ given < MaxItems
  /\ items' = "yielding" /\ given' = given + 1 /\ prod' = "got"
  /\ UNCHANGED <<limit, parent, cause, call, noted, reader, read, shown, reported>>
  /\ UNCHANGED <<ring, roomTok, end, rea, work>>

\* The loop breaks, because the context of the group has ended, or Push refuses the
\* item after a failure.
Drop ==
  /\ \/ /\ prod = "got" /\ cause # None
        /\ end' = IF parent = "ended" /\ "silent" \notin Break THEN <<"cancel", given - 1>> ELSE None
     \/ prod = "push" /\ failed /\ "late" \notin Break /\ UNCHANGED end
  /\ call' = [call EXCEPT ![given - 1] = "dropped"]
  /\ items' = "stopped" /\ prod' = "items"
  /\ UNCHANGED <<limit, parent, cause, given, noted, reader, read, shown, reported>>
  /\ UNCHANGED <<ring, roomTok, rea, work>>

ContextAlive ==
  /\ prod = "got" /\ cause = None /\ prod' = "push"
  /\ UNCHANGED <<view, ring, roomTok, end, rea, work>>

Push ==
  /\ prod = "push"
  /\ ~failed \/ "late" \in Break
  /\ call' = [call EXCEPT ![given - 1] = "queued"]
  /\ place' = [place EXCEPT ![given - 1] = "queued"] /\ pushed' = pushed + 1
  /\ prod' = IF refused THEN "refuse" ELSE "want"
  /\ WakeWorker(~refused, "producer", FALSE)
  /\ UNCHANGED <<limit, parent, cause, items, given, noted, reader, read, shown, reported>>
  /\ UNCHANGED <<out, taken, closed, failed, refused, roomTok, end, rea>>

\* Queue.refuse ends the item that is next for the workers. In the code, this is a part
\* of Push or Next. View has a step of its own for it.
RefuseQueued ==
  /\ taken < pushed
  /\ call' = [call EXCEPT ![taken] = "refused"]
  /\ place' = [place EXCEPT ![taken] = "done"] /\ taken' = taken + 1
  /\ UNCHANGED <<limit, parent, cause, items, given, noted, reader, read, shown, reported>>
  /\ UNCHANGED <<out, pushed, closed, failed, refused, roomTok, end, work>>

PushRefuses ==
  /\ prod = "refuse"
  /\ \/ RefuseQueued /\ WakeReader(taken) /\ UNCHANGED <<prod, rd, watch>>
     \/ taken = pushed /\ prod' = "want" /\ UNCHANGED <<view, ring, roomTok, end, rea, work>>

\* The user: items returns, panics, or calls runtime.Goexit.
ItemsEnd(how) ==
  /\ prod = "items" /\ items \in {"asked", "stopped"}
  /\ items' = how /\ prod' = "returned"
  /\ end' = CASE how = "ended" -> end
              [] how = "panicked" -> <<"panic", V!Issued>>
              [] how = "exited" -> <<"fail", V!Issued>>
  /\ UNCHANGED <<limit, parent, cause, given, call, noted, reader, read, shown, reported>>
  /\ UNCHANGED <<ring, roomTok, rea, work>>

\* stream.finish: Group.Fail. A cancel is not a failure of its own.
NoteEnd ==
  /\ prod = "returned" /\ prod' = "close"
  /\ IF end[1] \in {"panic", "fail"} THEN Record(end[2], end[1]) ELSE UNCHANGED <<noted, cause>>
  /\ UNCHANGED <<limit, parent, items, given, call, reader, read, shown, reported>>
  /\ UNCHANGED <<ring, roomTok, end, rea, work>>

\* Queue.Close, and then Group.Leave.
Close ==
  /\ prod = "close"
  /\ closed' = TRUE /\ prod' = "done"
  /\ woken' = woken + idle /\ idle' = 0
  /\ WakeReader(pushed)
  /\ UNCHANGED <<view, place, out, taken, pushed, failed, refused, roomTok, end, rd, watch, workers, waking, coming, looking>>

----------------------------------------------------------------------------
\* Queue.work, on a worker of the group

\* take: the worker gets an item, and wakes the next worker for the one behind it.
Take(from, i) ==
  /\ i = taken /\ taken < pushed /\ ~failed
  /\ place' = [place EXCEPT ![i] = "taken"] /\ taken' = taken + 1
  /\ WakeWorker(taken + 1 < pushed /\ "chain" \notin Break, from, FALSE)
  /\ UNCHANGED <<view, out, pushed, closed, failed, refused, pro, rea>>

\* take: there is none. The worker waits, or ends if none will come.
NoItem(from) ==
  /\ taken = pushed \/ failed
  /\ WakeWorker(FALSE, from, ~closed /\ ~failed)
  /\ UNCHANGED <<view, ring, pro, rea>>

From(from) ==
  \/ from = "coming" /\ coming > 0
  \/ from = "looking" /\ looking > 0
  \/ from = "woken" /\ woken > 0

\* The group starts no worker after the end of the context.
NotSpawned ==
  /\ coming > 0 /\ cause # None /\ coming' = coming - 1
  /\ UNCHANGED <<view, ring, pro, rea, workers, waking, looking, idle, woken>>

\* The context has not ended. It still can before f runs.
Admit(i) ==
  /\ place[i] = "taken" /\ cause = None
  /\ place' = [place EXCEPT ![i] = "admitted"]
  /\ UNCHANGED <<view, out, taken, pushed, closed, failed, refused, pro, rea, work>>

RefuseRun(i) ==
  /\ place[i] = "taken" /\ cause # None
  /\ call' = [call EXCEPT ![i] = "refused"] /\ place' = [place EXCEPT ![i] = "stores"]
  /\ UNCHANGED <<limit, parent, cause, items, given, noted, reader, read, shown, reported>>
  /\ UNCHANGED <<out, taken, pushed, closed, failed, refused, pro, rea, work>>

\* The user: f begins, and ends. Only a canceled call can return "cut".
Begin(i) ==
  /\ place[i] = "admitted" /\ call[i] = "queued"
  /\ call' = [call EXCEPT ![i] = "running"]
  /\ UNCHANGED <<limit, parent, cause, items, given, noted, reader, read, shown, reported, sched>>

End(i, how) ==
  /\ call[i] = "running"
  /\ how = "cut" => cause # None
  /\ call' = [call EXCEPT ![i] = how]
  /\ UNCHANGED <<limit, parent, cause, items, given, noted, reader, read, shown, reported, sched>>

\* Queue.fail, with Group.Fail. It comes before Store under the same lock. But the
\* producer reads the context without the lock, so it can see the cancel before Store.
NoteCall(i) ==
  /\ place[i] = "admitted" /\ call[i] \in {"fail", "panic"} /\ i \notin noted /\ "finish" \notin Break
  /\ failed' = TRUE /\ Record(i, call[i])
  /\ UNCHANGED <<limit, parent, items, given, call, reader, read, shown, reported>>
  /\ UNCHANGED <<place, out, taken, pushed, closed, refused, pro, rea, work>>

\* store. After a runtime.Goexit, the worker is gone. That
\* changes nothing here, because a worker takes no item after a failure.
Store(i) ==
  /\ place[i] = "stores" \/ (place[i] = "admitted" /\ call[i] \in V!CallOver)
  /\ call[i] \in {"fail", "panic"} => i \in noted \/ "finish" \in Break
  /\ place' = [place EXCEPT ![i] = "done"]
  /\ failed' = (failed \/ call[i] \in {"fail", "panic"})
  /\ WakeReader(i)
  /\ looking' = looking + 1
  /\ UNCHANGED <<limit, parent, cause, items, given, call, noted, reader, read, shown, reported>>
  /\ UNCHANGED <<out, taken, pushed, closed, refused, pro, rd, watch, workers, waking, coming, idle, woken>>

\* The mistake "finish": the reader can see the failure before tick knows about it.
NoteLate(i) ==
  /\ "finish" \in Break /\ place[i] = "done" /\ i \notin noted /\ call[i] \in {"fail", "panic"}
  /\ Record(i, call[i])
  /\ UNCHANGED <<limit, parent, items, given, call, reader, read, shown, reported, sched>>

----------------------------------------------------------------------------
\* The range: Queue.Next, the body of the loop, and stream.leave

MustRefuse == out = taken /\ cause # None /\ ~refused /\ "trust" \notin Break

\* Next: the context has ended, and no worker has the next item.
StartRefuse ==
  /\ rd = "next" /\ reader = "waiting" /\ MustRefuse
  /\ refused' = TRUE /\ rd' = "refuse"
  /\ UNCHANGED <<view, place, out, taken, pushed, closed, failed, pro, watch, readyTok, work>>

NextRefuses ==
  /\ rd = "refuse"
  /\ \/ RefuseQueued /\ UNCHANGED <<prod, rea>>
     \/ taken = pushed /\ rd' = "next" /\ UNCHANGED <<view, ring, pro, watch, readyTok, work>>

\* Next: the result is there. Its place is free again.
Got(i) ==
  /\ rd = "next" /\ reader = "waiting" /\ ~MustRefuse
  /\ i < pushed /\ place[i] = "done"
  /\ i = out \/ ("order" \in Break /\ i > out)
  /\ "ahead" \in Break => out + 1 < pushed \/ closed
  /\ out' = out + 1
  /\ roomTok' = (roomTok \/ prod = "sleep")
  /\ IF call[i] = "ok"
     THEN read' = read + 1 /\ reader' = "got" /\ UNCHANGED rd
     ELSE rd' = "show" /\ UNCHANGED <<read, reader>>
  /\ UNCHANGED <<limit, parent, cause, items, given, call, noted, shown, reported>>
  /\ UNCHANGED <<place, taken, pushed, closed, failed, refused, prod, end, watch, readyTok, work>>

GotEnd ==
  /\ rd = "next" /\ reader = "waiting" /\ out = pushed /\ closed
  /\ rd' = "end"
  /\ UNCHANGED <<view, ring, pro, watch, readyTok, work>>

Sleep ==
  /\ rd = "next" /\ reader = "waiting" /\ ~MustRefuse
  /\ IF out < pushed THEN place[out] # "done" \/ ("ahead" \in Break /\ out + 1 = pushed /\ ~closed) ELSE ~closed
  /\ rd' = "sleep" /\ watch' = (~refused /\ out >= taken)
  /\ UNCHANGED <<view, ring, pro, readyTok, work>>

Wake ==
  /\ rd = "sleep"
  /\ \/ readyTok /\ readyTok' = FALSE
     \/ watch /\ cause # None /\ UNCHANGED readyTok
  /\ rd' = "next"
  /\ UNCHANGED <<view, ring, pro, watch, work>>

\* The error of a call, or stream.end. An error that only repeats the end of the
\* context becomes the panic or the cancel behind it.
Show ==
  /\ \/ /\ rd = "show"
        /\ LET i == out - 1 IN
           shown' = IF call[i] \in {"fail", "panic"} THEN <<call[i], i>>
                    ELSE IF cause[1] = "panic" THEN cause ELSE <<"cancel", i>>
     \/ /\ rd = "end" /\ end # None
        /\ shown' = IF end[1] = "cancel" /\ cause[1] = "panic" THEN cause ELSE end
     \/ /\ "eager" \in Break /\ rd = "sleep"
        /\ \E i \in noted \cap Index : shown' = <<call[i], i>>
  /\ reader' = "got" /\ rd' = "next"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, noted, read, reported>>
  /\ UNCHANGED <<ring, pro, watch, readyTok, work>>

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

\* Nobody reads the items that no worker has taken. They are over when the range is.
Forget ==
  /\ reader = "leaving" /\ cause # None /\ prod = "done" /\ failed
  /\ RefuseQueued /\ UNCHANGED <<prod, rea>>

\* leave: Group.Finish has waited for the producer and the workers. Then the hook
\* gets the panics that the reader did not.
Return ==
  /\ reader = "leaving"
  /\ cause # None \/ "leave" \in Break
  /\ \/ /\ prod = "done" /\ coming = 0 /\ looking = 0 /\ idle = 0 /\ woken = 0
        /\ \A i \in Index : place[i] \in {"none", "done"}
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
  \/ HasRoom \/ SkipRoom \/ WaitRoom \/ WakeRoom \/ MayAsk \/ Ask \/ Stop \/ Drop \/ ContextAlive
  \/ Push \/ PushRefuses \/ NoteEnd \/ Close \/ NotSpawned
  \/ \E from \in {"coming", "looking", "woken"} : From(from) /\ (NoItem(from) \/ \E i \in Index : Take(from, i))
  \/ \E i \in Index : Admit(i) \/ RefuseRun(i) \/ Begin(i) \/ NoteCall(i) \/ Store(i) \/ NoteLate(i) \/ Got(i)
  \/ StartRefuse \/ NextRefuses \/ GotEnd \/ Sleep \/ Wake \/ Show \/ Complete \/ CancelLeft \/ Forget \/ Return

\* Each step moves an item, the producer, a worker or the reader forward, so each run is
\* finite. One fairness for all is enough.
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
Busy == {i \in Index : place[i] \in {"taken", "admitted", "stores"}}

\* Mostly one worker is on its way. After Close there can be more, because a worker that
\* Close woke can start one too.
TypeOK ==
  /\ V!TypeOK
  /\ 0 <= out /\ out <= taken /\ taken <= pushed /\ pushed <= MaxItems
  /\ workers \in 0..limit /\ coming \in 0..limit /\ looking \in 0..limit /\ idle \in 0..limit /\ woken \in 0..limit
  /\ rd \in {"next", "refuse", "sleep", "show", "end"}

\* The group has a slot for each worker, so startWorker never waits. The ring has a
\* place for each item.
PlaceForEachItem == pushed - out <= limit
SlotForEachWorker == coming + looking + idle + woken + Cardinality(Busy) <= workers /\ workers <= limit

\* An item waits for a worker only if all of them are busy, or one is on its way. So a
\* slow call never holds back the item behind it.
NothingHeldBack ==
  (taken < pushed /\ ~failed /\ cause = None) =>
    waking \/ looking > 0 \/ Cardinality(Busy) = limit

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
