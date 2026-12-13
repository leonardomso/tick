------------------------------- MODULE Unordered -------------------------------
\* tick.StreamUnordered: the scheduler of internal/stream with byEnd, on a queue of
\* internal/item with ByEnd, and a group of internal/group that a failure cancels.
\*
\* The workers, the producer and the wakes are those of ../stream/Stream.tla. The rest
\* differs: a result takes the next free place and not that of its item, and the first
\* failure in time ends the stream.
\*
\* A step of the queue is what the code does under the lock of the queue. A failure takes
\* two steps under one lock, because others see the cancel of the group without the lock.
\*
\* Checked with everystate 0.4.10, with every promise below:
\*
\*   items  limits   states found
\*   3      1, 2     2,181,192   Unordered.cfg, and UnorderedBlocks.cfg, in which items and
\*                               the first call may block
\*   3      3        23,638,924  LargeUnorderedShort.cfg, without ReadyIsGiven and RangeEnds
\*   4      1, 2     4,468,912   LargeUnordered.cfg
\*
\* Four items with limit 3 need more than 8 GB of memory. Larger sizes run with -simulate
\* and Unordered.simulate.
EXTENDS Integers, FiniteSets, Sequences

CONSTANTS
  MaxItems, \* items gives at most this many
  Limits,   \* the limits to check
  Blocks,   \* TRUE: items and the first call may block for ever
  Break     \* the mistakes to make on purpose, or {}

\* What the user sees.
VARIABLES
  limit,
  parent,   \* the context of the caller: alive, asked (cancel was called), ended
  cause,    \* why the context that f gets has ended: <<kind, item>>
  items,    \* the sequence: idle, asked, yielding, stopped (yield was false), or its end
  given,    \* how many items it gave
  call,     \* f, for each item
  reader,   \* waiting, got (a result, not yet in the body), body, leaving, returned
  read,     \* how many results the reader got
  shown,    \* the error that the reader got: <<kind, item>>
  reported  \* the panics that went to the hook

\* What happened in time. The code does not have these. The promises use them.
VARIABLES
  first,    \* the first failure that tick recorded
  before    \* how many results were ready before it

VARIABLES
  place,   \* each item: none, queued, taken (by a worker), admitted (it will call f), stores, done
  ring,    \* Queue.ring from Queue.read to Queue.ended: the item of each result
  out,     \* Queue.read
  taken,   \* Queue.taken
  pushed,  \* Queue.pushed
  closed,  \* Queue.closed
  cut,     \* Queue.cut
  failed,  \* Queue.failed
  refused, \* Queue.refused
  lock,    \* who is between the two steps of a failure: an item, the producer, or nobody
  prod,    \* where produce is
  roomTok, \* Queue.room has a token
  end,     \* stream.end
  rd,      \* where the reader is
  got,     \* the item of the result that Next returned, until the body has it
  watch,   \* the reader sleeps, and the end of the context wakes it too
  readyTok, \* Queue.ready has a token
  workers, \* Queue.workers
  waking,  \* Queue.waking
  coming,  \* workers that were started and have not looked for an item
  looking, \* workers that stored a result, and now look for an item
  idle,    \* workers that wait on Queue.items
  woken    \* workers that got the signal, but do not run yet

ghost == <<first, before>>
queue == <<place, ring, out, taken, pushed, closed, cut, failed, refused>>
pro   == <<prod, roomTok, end>>
rea   == <<rd, got, watch, readyTok>>
work  == <<workers, waking, coming, looking, idle, woken>>
sched == <<queue, lock, pro, rea, work>>
vars  == <<limit, parent, cause, items, given, call, reader, read, shown, reported, ghost, sched>>

Index     == 0..(MaxItems - 1)
None      == <<"none", 0>>
CutShort  == <<"cancel", 0>> \* the reader cannot tell which item it was
Working   == {"queued", "running"}
Cut       == {"cut", "refused"}
CallOver  == {"ok", "fail", "panic"} \cup Cut
ItemsOver == {"ended", "panicked", "exited"}
Kinds     == {"none", "fail", "panic", "cancel", "parent", "left"}
Nobody    == -1
Producer  == MaxItems
Free      == lock = Nobody
Ended     == out + Len(ring) \* Queue.ended, as long as Queue.cut is false

\* The index of the next call. An error of items itself has this index too.
Issued == Cardinality({i \in Index : call[i] \notin {"none", "dropped"}})
Panics == {i \in Index : call[i] = "panic"} \cup (IF items = "panicked" THEN {Issued} ELSE {})
Unseen == IF shown[1] = "panic" THEN Panics \ {shown[2]} ELSE Panics
Busy   == {i \in Index : place[i] \in {"taken", "admitted", "stores"}}

Init ==
  /\ limit \in Limits
  /\ parent = "alive" /\ cause = None
  /\ items = "idle" /\ given = 0
  /\ call = [i \in Index |-> "none"]
  /\ reader = "waiting" /\ read = 0 /\ shown = None /\ reported = {}
  /\ first = None /\ before = 0
  /\ place = [i \in Index |-> "none"] /\ ring = <<>> /\ out = 0 /\ taken = 0 /\ pushed = 0
  /\ closed = FALSE /\ cut = FALSE /\ failed = FALSE /\ refused = FALSE /\ lock = Nobody
  /\ prod = "want" /\ roomTok = FALSE /\ end = None
  /\ rd = "next" /\ got = Nobody /\ watch = FALSE /\ readyTok = FALSE
  /\ workers = 0 /\ waking = FALSE /\ coming = 0 /\ looking = 0 /\ idle = 0 /\ woken = 0

----------------------------------------------------------------------------
\* Contexts

\* The user calls cancel. The context ends some time after that.
Cancel ==
  /\ parent = "alive" /\ parent' = "asked"
  /\ UNCHANGED <<limit, cause, items, given, call, reader, read, shown, reported, ghost, sched>>

ParentEnds ==
  /\ parent = "asked" /\ parent' = "ended"
  /\ UNCHANGED <<limit, cause, items, given, call, reader, read, shown, reported, ghost, sched>>

\* The end of a context reaches its children a moment later.
Propagate ==
  /\ parent = "ended" /\ cause = None /\ cause' = <<"parent", 0>>
  /\ UNCHANGED <<limit, parent, items, given, call, reader, read, shown, reported, ghost, sched>>

\* A failure happens now. The ring has no error yet if it is the first one.
Happens(failure) ==
  IF first = None THEN first' = failure /\ before' = Ended ELSE UNCHANGED ghost

\* Queue.fail, with Group.Fail, for an error that does not just repeat a cancel.
Record(failure) ==
  /\ failed' = TRUE
  /\ cause' = IF cause = None /\ "cancel" \notin Break THEN failure ELSE cause
  /\ Happens(failure)

\* The wakes: a token in a channel, if somebody sleeps.
WakeReader(at) ==
  IF rd = "sleep" /\ at = out /\ "deaf" \notin Break THEN readyTok' = TRUE ELSE UNCHANGED readyTok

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
\* Push has left a place, and so it does not see a failure then.
HasRoom ==
  /\ prod = "want"
  /\ pushed - read < limit \/ (pushed - out < limit /\ ~failed /\ Free) \/ "room" \in Break
  /\ prod' = "wanted"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<queue, lock, roomTok, end, rea, work>>

\* Queue.Room: the context has ended.
SkipRoom ==
  /\ prod = "want" /\ cause # None /\ ~failed /\ Free
  /\ prod' = "wanted"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<queue, lock, roomTok, end, rea, work>>

WaitRoom ==
  /\ prod = "want" /\ pushed - out >= limit /\ ~failed /\ cause = None /\ Free
  /\ prod' = "sleep"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<queue, lock, roomTok, end, rea, work>>

WakeRoom ==
  /\ prod = "sleep"
  /\ \/ roomTok /\ roomTok' = FALSE
     \/ cause # None /\ UNCHANGED roomTok
  /\ prod' = "want"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<queue, lock, end, rea, work>>

\* wantsItem: the context is alive, or its end may have cut more items.
MayAsk ==
  /\ prod = "wanted"
  /\ cause = None \/ parent = "ended"
  /\ ~("complete" \in Break /\ parent = "ended")
  /\ prod' = "ask"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<queue, lock, roomTok, end, rea, work>>

\* wantsItem returns true, and the loop runs items.
Ask ==
  /\ prod = "ask"
  /\ items' = "asked" /\ prod' = "items"
  /\ UNCHANGED <<limit, parent, cause, given, call, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<queue, lock, roomTok, end, rea, work>>

\* wantsItem returns false.
Stop ==
  /\ \/ prod = "want" /\ failed /\ UNCHANGED end
     \/ prod = "wanted" /\ cause # None /\ parent # "ended" /\ UNCHANGED end
     \/ "complete" \in Break /\ prod = "wanted" /\ parent = "ended" /\ end' = CutShort
  /\ items' = "stopped" /\ prod' = "items"
  /\ UNCHANGED <<limit, parent, cause, given, call, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<queue, lock, roomTok, rea, work>>

\* The user: items yields an item.
Give ==
  /\ prod = "items" /\ items = "asked" /\ given < MaxItems
  /\ items' = "yielding" /\ given' = given + 1 /\ prod' = "got"
  /\ UNCHANGED <<limit, parent, cause, call, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<queue, lock, roomTok, end, rea, work>>

\* The loop breaks, because the context of the group has ended, or Push refuses the
\* item after a failure.
Drop ==
  /\ \/ /\ prod = "got" /\ cause # None
        /\ end' = IF parent = "ended" /\ "silent" \notin Break THEN CutShort ELSE None
     \/ prod = "push" /\ failed /\ Free /\ "late" \notin Break /\ UNCHANGED end
  /\ call' = [call EXCEPT ![given - 1] = "dropped"]
  /\ items' = "stopped" /\ prod' = "items"
  /\ UNCHANGED <<limit, parent, cause, given, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<queue, lock, roomTok, rea, work>>

ContextAlive ==
  /\ prod = "got" /\ cause = None /\ prod' = "push"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<queue, lock, roomTok, end, rea, work>>

\* After the reader has refused items, Push refuses this one too.
Push ==
  /\ prod = "push" /\ Free
  /\ ~failed \/ "late" \in Break
  /\ LET i == given - 1 IN
     /\ i = pushed /\ pushed' = pushed + 1 /\ prod' = "want"
     /\ IF refused
        THEN /\ call' = [call EXCEPT ![i] = "refused"] /\ place' = [place EXCEPT ![i] = "done"]
             /\ taken' = taken + 1 /\ ring' = Append(ring, i)
             /\ Happens(CutShort) /\ WakeReader(Ended) /\ UNCHANGED work
        ELSE /\ call' = [call EXCEPT ![i] = "queued"] /\ place' = [place EXCEPT ![i] = "queued"]
             /\ WakeWorker(TRUE, "producer", FALSE)
             /\ UNCHANGED <<taken, ring, ghost, readyTok>>
  /\ UNCHANGED <<limit, parent, cause, items, given, reader, read, shown, reported>>
  /\ UNCHANGED <<out, closed, cut, failed, refused, lock, roomTok, end, rd, got, watch>>

\* The user: items returns, panics, or calls runtime.Goexit.
ItemsEnd(how) ==
  /\ prod = "items" /\ items \in {"asked", "stopped"}
  /\ items' = how /\ prod' = "returned"
  /\ end' = CASE how = "ended" -> end
              [] how = "panicked" -> <<"panic", Issued>>
              [] how = "exited" -> <<"fail", Issued>>
  /\ UNCHANGED <<limit, parent, cause, given, call, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<queue, lock, roomTok, rea, work>>

\* Queue.Fail, up to the cancel of the group.
NoteEnd ==
  /\ prod = "returned" /\ Free /\ end # None /\ prod' = "close"
  /\ lock' = IF "split" \in Break THEN Nobody ELSE Producer
  /\ IF end[1] = "cancel" THEN Happens(end) /\ UNCHANGED <<failed, cause>> ELSE Record(end)
  /\ UNCHANGED <<limit, parent, items, given, call, reader, read, shown, reported>>
  /\ UNCHANGED <<place, ring, out, taken, pushed, closed, cut, refused, roomTok, end, rea, work>>

\* The rest of Queue.Fail, or Queue.Close. Then Group.Leave.
Close ==
  /\ \/ prod = "returned" /\ Free /\ end = None
     \/ prod = "close" /\ (lock = Producer \/ ("split" \in Break /\ Free))
  /\ cut' = (end # None /\ "queued" \notin Break)
  /\ ring' = IF cut' /\ "lost" \in Break THEN <<>> ELSE ring
  /\ closed' = TRUE /\ prod' = "done" /\ lock' = Nobody
  /\ woken' = woken + idle /\ idle' = 0
  /\ WakeReader(IF cut' THEN out ELSE pushed)
  /\ UNCHANGED <<limit, parent, cause, items, given, call, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<place, out, taken, pushed, failed, refused, roomTok, end, rd, got, watch, workers, waking, coming, looking>>

----------------------------------------------------------------------------
\* Queue.work, on a worker of the group

\* take: the worker gets an item, and wakes the next worker for the one behind it.
Take(from, i) ==
  /\ Free
  /\ i = taken /\ taken < pushed /\ (~failed \/ "start" \in Break)
  /\ place' = [place EXCEPT ![i] = "taken"] /\ taken' = taken + 1
  /\ WakeWorker(taken + 1 < pushed /\ "chain" \notin Break, from, FALSE)
  /\ UNCHANGED <<limit, parent, cause, items, given, call, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<ring, out, pushed, closed, cut, failed, refused, lock, pro, rea>>

\* take: there is none. The worker waits, or ends if none will come. This also stands for
\* a worker that a runtime.Goexit ended, because it comes after a failure.
NoItem(from) ==
  /\ Free
  /\ taken = pushed \/ failed
  /\ WakeWorker(FALSE, from, ~closed /\ ~failed)
  /\ UNCHANGED <<limit, parent, cause, items, given, call, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<queue, lock, pro, rea>>

From(from) ==
  \/ from = "coming" /\ coming > 0
  \/ from = "looking" /\ looking > 0
  \/ from = "woken" /\ woken > 0

\* The group starts no worker after the end of the context.
NotSpawned ==
  /\ coming > 0 /\ cause # None /\ coming' = coming - 1
  /\ UNCHANGED <<limit, parent, cause, items, given, call, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<queue, lock, pro, rea, workers, waking, looking, idle, woken>>

\* The context has not ended. It still can before f runs.
Admit(i) ==
  /\ place[i] = "taken" /\ cause = None
  /\ place' = [place EXCEPT ![i] = "admitted"]
  /\ UNCHANGED <<limit, parent, cause, items, given, call, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<ring, out, taken, pushed, closed, cut, failed, refused, lock, pro, rea, work>>

RefuseRun(i) ==
  /\ place[i] = "taken" /\ cause # None
  /\ call' = [call EXCEPT ![i] = "refused"] /\ place' = [place EXCEPT ![i] = "stores"]
  /\ UNCHANGED <<limit, parent, cause, items, given, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<ring, out, taken, pushed, closed, cut, failed, refused, lock, pro, rea, work>>

\* The user: f begins, and ends. Only a canceled call can return "cut", which is an error
\* that only repeats the cancel. A runtime.Goexit is a "fail".
Begin(i) ==
  /\ place[i] = "admitted" /\ call[i] = "queued"
  /\ call' = [call EXCEPT ![i] = "running"]
  /\ UNCHANGED <<limit, parent, cause, items, given, reader, read, shown, reported, ghost, sched>>

End(i, how) ==
  /\ call[i] = "running"
  /\ how = "cut" => cause # None
  /\ call' = [call EXCEPT ![i] = how]
  /\ UNCHANGED <<limit, parent, cause, items, given, reader, read, shown, reported, ghost, sched>>

\* store, up to the cancel of the group.
NoteCall(i) ==
  /\ place[i] = "admitted" /\ call[i] \in {"fail", "panic"} /\ Free
  /\ place' = [place EXCEPT ![i] = "stores"]
  /\ lock' = IF "split" \in Break THEN Nobody ELSE i
  /\ Record(<<call[i], i>>)
  /\ UNCHANGED <<limit, parent, items, given, call, reader, read, shown, reported>>
  /\ UNCHANGED <<ring, out, taken, pushed, closed, cut, refused, pro, rea, work>>

\* The rest of store: the result takes the next place, if items has not failed.
Store(i) ==
  /\ \/ place[i] = "stores" /\ call[i] \in {"fail", "panic"} /\ (lock = i \/ ("split" \in Break /\ Free))
     \/ place[i] = "stores" /\ call[i] = "refused" /\ Free
     \/ place[i] = "admitted" /\ call[i] \in {"ok", "cut"} /\ Free
  /\ place' = [place EXCEPT ![i] = "done"] /\ ring' = (IF cut THEN ring ELSE Append(ring, i)) /\ lock' = Nobody
  /\ IF call[i] \in Cut THEN Happens(CutShort) ELSE UNCHANGED ghost
  /\ IF cut THEN UNCHANGED readyTok ELSE WakeReader(Ended)
  /\ looking' = looking + 1
  /\ UNCHANGED <<limit, parent, cause, items, given, call, reader, read, shown, reported>>
  /\ UNCHANGED <<out, taken, pushed, closed, cut, failed, refused, pro, rd, got, watch, workers, waking, coming, idle, woken>>

----------------------------------------------------------------------------
\* The range: Queue.Next, the body of the loop, and stream.leave

\* Where Next is, under its lock. The mistake "own" waits for the items before this one,
\* as a Stream does.
InNext     == rd = "next" /\ reader = "waiting" /\ Free
MustRefuse == ~cut /\ out = taken /\ cause # None /\ ~refused /\ "trust" \notin Break
Ready      == ring # <<>> /\ ("own" \in Break => \A j \in 0..Head(ring) : place[j] = "done")
AtEnd      == closed /\ ~Ready /\ (out = pushed \/ cut)

\* Next: the context has ended, and no worker has an item.
Refuse ==
  /\ InNext /\ MustRefuse
  /\ refused' = TRUE
  /\ LET left == {i \in Index : taken <= i /\ i < pushed} IN
     /\ call' = [i \in Index |-> IF i \in left THEN "refused" ELSE call[i]]
     /\ place' = [i \in Index |-> IF i \in left THEN "done" ELSE place[i]]
     /\ ring' = ring \o [k \in 1..Cardinality(left) |-> taken + k - 1]
     /\ IF left # {} THEN Happens(CutShort) ELSE UNCHANGED ghost
  /\ taken' = pushed
  /\ UNCHANGED <<limit, parent, cause, items, given, reader, read, shown, reported>>
  /\ UNCHANGED <<out, pushed, closed, cut, failed, lock, pro, rea, work>>

\* Next: the result is there. Its place is free again.
Got(at) ==
  /\ InNext /\ ~MustRefuse
  /\ at = out /\ Ready
  /\ out' = out + 1 /\ ring' = Tail(ring) /\ got' = Head(ring)
  /\ roomTok' = (roomTok \/ (prod = "sleep" /\ "dull" \notin Break))
  /\ IF call[Head(ring)] = "ok"
     THEN read' = read + 1 /\ reader' = "got" /\ UNCHANGED rd
     ELSE rd' = "show" /\ UNCHANGED <<read, reader>>
  /\ UNCHANGED <<limit, parent, cause, items, given, call, shown, reported, ghost>>
  /\ UNCHANGED <<place, taken, pushed, closed, cut, failed, refused, lock, prod, end, watch, readyTok, work>>

GotEnd ==
  /\ InNext /\ ~MustRefuse /\ AtEnd
  /\ rd' = "end"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<queue, lock, pro, got, watch, readyTok, work>>

Sleep ==
  /\ InNext /\ ~AtEnd /\ ~MustRefuse /\ ~Ready
  /\ rd' = "sleep" /\ watch' = (~refused /\ out >= taken)
  /\ UNCHANGED <<limit, parent, cause, items, given, call, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<queue, lock, pro, got, readyTok, work>>

Wake ==
  /\ rd = "sleep"
  /\ \/ readyTok /\ readyTok' = FALSE
     \/ watch /\ cause # None /\ UNCHANGED readyTok
  /\ rd' = "next"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, reader, read, shown, reported, ghost>>
  /\ UNCHANGED <<queue, lock, pro, got, watch, work>>

\* The error of a call, or stream.end.
Show ==
  /\ \/ /\ rd = "show"
        /\ shown' = IF call[got] \in Cut THEN CutShort ELSE <<call[got], got>>
     \/ rd = "end" /\ end # None /\ shown' = end
  /\ reader' = "got" /\ rd' = "next"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, read, reported, ghost>>
  /\ UNCHANGED <<queue, lock, pro, got, watch, readyTok, work>>

Complete ==
  /\ rd = "end" /\ end = None /\ reader = "waiting"
  /\ reader' = "leaving"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, read, shown, reported, ghost, sched>>

Body ==
  /\ reader = "got" /\ reader' = "body" /\ got' = Nobody
  /\ UNCHANGED <<limit, parent, cause, items, given, call, read, shown, reported, ghost>>
  /\ UNCHANGED <<queue, lock, pro, rd, watch, readyTok, work>>

More ==
  /\ reader = "body"
  /\ shown = None \/ "more" \in Break
  /\ reader' = "waiting"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, read, shown, reported, ghost, sched>>

Leave ==
  /\ reader = "body" /\ reader' = "leaving"
  /\ UNCHANGED <<limit, parent, cause, items, given, call, read, shown, reported, ghost, sched>>

\* leave: Group.Cancel.
CancelLeft ==
  /\ reader = "leaving" /\ cause = None /\ "leave" \notin Break
  /\ cause' = <<"left", 0>>
  /\ UNCHANGED <<limit, parent, items, given, call, reader, read, shown, reported, ghost, sched>>

\* leave: Group.Finish has waited for the producer and the workers. Then the hook gets the
\* panics that the reader did not. Nobody reads the items that no worker has taken.
Return ==
  /\ reader = "leaving"
  /\ cause # None \/ "leave" \in Break
  /\ \/ prod = "done" /\ coming = 0 /\ looking = 0 /\ idle = 0 /\ woken = 0 /\ Busy = {}
     \/ "wait" \in Break
  /\ reader' = "returned"
  /\ call' = [i \in Index |-> IF place[i] = "queued" THEN "refused" ELSE call[i]]
  /\ reported' = IF "report" \in Break THEN {} ELSE Unseen
  /\ UNCHANGED <<limit, parent, cause, items, given, read, shown, ghost, sched>>

----------------------------------------------------------------------------
User ==
  \/ Body \/ More \/ Leave
  \/ \E i \in Index, how \in {"ok", "fail", "panic", "cut"} : (Blocks => i # 0) /\ End(i, how)

\* What may block for ever.
May ==
  \/ Give \/ \E how \in ItemsOver : ItemsEnd(how)
  \/ \E how \in {"ok", "fail", "panic", "cut"} : End(0, how)

Tick ==
  \/ ParentEnds \/ Propagate
  \/ HasRoom \/ SkipRoom \/ WaitRoom \/ WakeRoom \/ MayAsk \/ Ask \/ Stop \/ Drop \/ ContextAlive
  \/ Push \/ NoteEnd \/ Close \/ NotSpawned
  \/ \E from \in {"coming", "looking", "woken"} : From(from) /\ (NoItem(from) \/ \E i \in Index : Take(from, i))
  \/ \E i \in Index : Admit(i) \/ RefuseRun(i) \/ Begin(i) \/ NoteCall(i) \/ Store(i) \/ Got(i)
  \/ Refuse \/ GotEnd \/ Sleep \/ Wake \/ Show \/ Complete \/ CancelLeft \/ Return

\* Each step moves an item, the producer, a worker or the reader forward, so each run is
\* finite. One fairness for all is enough.
Fair == Tick \/ User \/ (~Blocks /\ May)
Next == Cancel \/ Tick \/ User \/ May
Spec == Init /\ [][Next]_vars /\ WF_vars(Fair)

\* For -simulate only. Most random runs end after a few steps. This keeps those in which
\* nothing goes wrong before the reader is near the last items.
LongRun ==
  LET far == MaxItems - 4 IN
  /\ read >= far \/ (parent = "alive" /\ reader # "leaving")
  /\ \A i \in Index : i < far => call[i] \notin {"fail", "panic", "cut"}
  /\ items \in ItemsOver => given = MaxItems \/ cause # None

----------------------------------------------------------------------------
\* The places of the ring

TypeOK ==
  /\ parent \in {"alive", "asked", "ended"}
  /\ cause[1] \in Kinds /\ shown[1] \in Kinds /\ first[1] \in Kinds
  /\ items \in {"idle", "asked", "yielding", "stopped"} \cup ItemsOver
  /\ reader \in {"waiting", "got", "body", "leaving", "returned"}
  /\ rd \in {"next", "sleep", "show", "end"}
  /\ workers \in 0..limit /\ coming \in 0..limit /\ looking \in 0..limit /\ idle \in 0..limit /\ woken \in 0..limit

\* The place that store takes is never that of an item that still waits, and the items
\* without a result are with a worker.
PlaceIsFree ==
  /\ Ended <= taken /\ taken <= pushed
  /\ ~cut => taken - Ended = Cardinality(Busy)
PlaceForEachItem  == pushed - out <= limit
SlotForEachWorker == coming + looking + idle + woken + Cardinality(Busy) <= workers /\ workers <= limit

\* An item waits for a worker only if all of them are busy, or one is on its way. So a
\* slow call never holds back the item behind it.
NothingHeldBack ==
  (taken < pushed /\ ~failed /\ cause = None) =>
    waking \/ looking > 0 \/ Cardinality(Busy) = limit

\* The producer sleeps only if there is no place.
ProducerWakes == prod = "sleep" /\ ~roomTok /\ cause = None => pushed - out >= limit

----------------------------------------------------------------------------
\* The promises. They use only what the user sees and what happened in time.

Unread == Cardinality({i \in Index : call[i] \in Working \cup CallOver}) - read

RunningBounded == Cardinality({i \in Index : call[i] = "running"}) <= limit
UnreadBounded  == Unread <= limit

\* The reader gets the results from before the first failure, then the failure, and then
\* nothing.
FirstFailure ==
  /\ first # None => read <= before
  /\ shown # None => shown = first /\ read = before
NothingAfterError == [][shown # None => shown' = shown /\ read' = read /\ reader' # "waiting"]_vars

FailureCancels ==
  /\ first # None => cause # None
  /\ cause[1] \in {"fail", "panic"} => cause = first
  /\ cause[1] = "parent" => parent = "ended"
  /\ cause[1] = "left" => reader \in {"leaving", "returned"}

\* failed is that tick knows about a failure that is not just a cancel.
NoStartAfterFailure ==
  [][failed => \A i \in Index :
       /\ call[i] = "none" => call'[i] # "queued"
       /\ place[i] = "queued" => place'[i] # "taken"]_vars

NothingRunsAfter == reader = "returned" => items \in ItemsOver /\ \A i \in Index : call[i] \notin Working

\* A cancel is an error only if it cut work, and then it always is.
CompleteHasNoError ==
  shown[1] = "cancel" => parent = "ended" /\ \E i \in Index : call[i] \in Cut \cup {"dropped"}
CutIsShown ==
  [][reader = "waiting" /\ reader' = "leaving" =>
       items = "ended" /\ read = given /\ \A i \in Index : call[i] \in {"none", "ok"}]_vars

PanicsSeen == reader = "returned" => reported = Unseen

\* A result that is ready goes to the reader, also while items or another call blocks.
ReadyIsGiven ==
  \A n \in Index :
    (reader = "waiting" /\ read = n /\ \E i \in Index : place[i] = "done" /\ call[i] = "ok"
       /\ Cardinality({j \in Index : place[j] = "done" /\ call[j] = "ok"}) > n /\ first = None) ~> (read > n)
RangeEnds == <>(reader = "returned")
=============================================================================
