-------------------------------- MODULE Map --------------------------------
\* work in internal/item/item.go: workers that take the items of a slice, or the
\* numbers of a ForEachIndex. The loops of run and rest have the same steps. rest has
\* no first item.
\*
\* The model of the group is in models/group. Here, the group is only what Map
\* needs of it: a limit, a context, and a Run that waits for the workers.
\*
\* Checked with everystate 0.4.10. The number is that of distinct states.
\*
\*   Map            4 items, limit 3       36,164
\*   MapFewItems    2 items, limit 4          390
\*   MapAll         4 items, limit 3  200,493
\*
\* LargeMap has 7 items and limit 4.
EXTENDS Naturals, FiniteSets

CONSTANTS
  N,         \* number of items
  Limit,     \* the limit of Map
  MayCancel, \* the parent context can end
  All,       \* MapAll: a failure does not end the worker, and only a panic ends the context
  Mistake    \* "none", or the mistake of a Broken config

Items   == 1..N
Min(a, b) == IF a < b THEN a ELSE b
Highest == Min(Limit, N)

VARIABLES
  next,    \* next: number of items taken, and of tries to take one after the last
  count,   \* workers: number of times that a worker wanted to start one more
  ended,   \* "no", or who ended the context: "parent" or "failure"
  item,    \* item[i]: what happens to item i
  first,   \* item[i] was the first one of its worker
  writes,  \* writes[i]: how often results[i] was written
  failed,  \* a call failed
  cut,     \* the parent context cut work: Map returns its error
  opener,  \* the worker that the body starts: "given" until it runs
  \* The other variables count workers that have no item. Two of them at the same
  \* step are equal.
  given,   \* started by another worker, but not running yet
  fresh,   \* before their first item
  ready,   \* before another item
  returned \* Map has returned

vars == <<next, count, ended, item, first, writes, failed, cut, opener, given, fresh, ready, returned>>

Init ==
  /\ next = 0 /\ count = 0 /\ ended = "no"
  /\ item = [i \in Items |-> "left"] /\ first = [i \in Items |-> FALSE]
  /\ writes = [i \in Items |-> 0]
  /\ failed = FALSE /\ cut = FALSE
  /\ opener = "given" /\ given = 0 /\ fresh = 0 /\ ready = 0
  /\ returned = FALSE

InHand(i) == item[i] \notin {"left", "done", "failed", "cut"}
\* "helps": the item is done, but its worker starts more workers before the next one.
Workers == (IF opener = "given" THEN 1 ELSE 0) + given + fresh + ready + Cardinality({i \in Items : InHand(i)})

\* Group.noteParent
NoteCut == cut' = (cut \/ ended = "parent")

\* helperTask.run, or the refusal in Group.add, of the worker that the body starts.
\* If it does not run, no item does, so this is a failure.
Open ==
  /\ opener = "given" /\ opener' = "started"
  /\ IF ended = "no" THEN fresh' = fresh + 1 /\ UNCHANGED cut ELSE NoteCut /\ UNCHANGED fresh
  /\ UNCHANGED <<next, count, ended, item, first, writes, failed, given, ready, returned>>

\* helperTask.run of another worker. The one that started it still takes items, and
\* so it sees the end of the context itself, if items remain.
Begin ==
  /\ given > 0 /\ given' = given - 1
  /\ IF ended = "no" THEN fresh' = fresh + 1 /\ UNCHANGED cut
     ELSE /\ UNCHANGED fresh
          /\ IF Mistake = "refusal fails" THEN NoteCut ELSE UNCHANGED cut
  /\ UNCHANGED <<next, count, ended, item, first, writes, failed, opener, ready, returned>>

\* work.take: next.Add(1). isFirst is the variable first of the loop.
Take(isFirst) ==
  /\ IF isFirst THEN fresh > 0 /\ fresh' = fresh - 1 /\ UNCHANGED ready
                ELSE ready > 0 /\ ready' = ready - 1 /\ UNCHANGED fresh
  /\ next' = next + 1
  /\ IF next < N
       THEN /\ item' = [item EXCEPT ![next + 1] = "taken"]
            /\ first' = [first EXCEPT ![next + 1] = isFirst]
       ELSE UNCHANGED <<item, first>>
  /\ UNCHANGED <<count, ended, writes, failed, cut, opener, given, returned>>

\* The mistake "load and store": a second worker takes an item that another one
\* has taken.
TakeAgain(i) ==
  /\ Mistake = "load and store" /\ ready + fresh > 0
  /\ item[i] = "done" /\ writes[i] = 1
  /\ IF ready > 0 THEN ready' = ready - 1 /\ UNCHANGED fresh ELSE fresh' = fresh - 1 /\ UNCHANGED ready
  /\ item' = [item EXCEPT ![i] = "taken"] /\ first' = [first EXCEPT ![i] = FALSE]
  /\ UNCHANGED <<next, count, ended, writes, failed, cut, opener, given, returned>>

\* work: is the context still alive?
Look(i) ==
  /\ item[i] = "taken"
  /\ IF ended # "no" /\ Mistake # "no look"
       THEN item' = [item EXCEPT ![i] = "cut"] /\ NoteCut
       ELSE /\ item' = [item EXCEPT ![i] = IF first[i] /\ (i < N \/ Mistake = "starts too many") THEN "counts" ELSE "starts"]
            /\ UNCHANGED cut
  /\ UNCHANGED <<next, count, ended, first, writes, failed, opener, given, fresh, ready, returned>>

\* work: workers.Add(1) < highest
Count(i) ==
  /\ item[i] = "counts"
  /\ count' = count + 1
  /\ item' = [item EXCEPT ![i] = IF count + 1 < Highest \/ Mistake = "no count" THEN "spawns" ELSE "starts"]
  /\ UNCHANGED <<next, ended, first, writes, failed, cut, opener, given, fresh, ready, returned>>

\* work: SpawnExtra. In a full group it would wait, for the slot of its own worker.
Spawn(i) ==
  /\ item[i] = "spawns"
  /\ item' = [item EXCEPT ![i] = "starts"]
  /\ IF ended # "no"
       THEN /\ UNCHANGED given
            /\ IF Mistake = "refusal fails" THEN NoteCut ELSE UNCHANGED cut
       ELSE Workers < Limit /\ given' = given + 1 /\ UNCHANGED cut
  /\ UNCHANGED <<next, count, ended, first, writes, failed, opener, fresh, ready, returned>>

\* run or rest calls the function of the user, through core.Exec if there is a hook.
Call(i) ==
  /\ item[i] = "starts"
  /\ item' = [item EXCEPT ![i] = "runs"]
  /\ UNCHANGED <<next, count, ended, first, writes, failed, cut, opener, given, fresh, ready, returned>>

\* It returns, and the worker writes results[i]. ForEach has no results, but the count
\* of the writes is then that of the calls. After a failure, the worker ends.
\* runtime.Goexit and a panic are failures too. If the first item of a worker was
\* slow, the worker goes on with startAll.
End(i) ==
  /\ item[i] = "runs"
  /\ writes' = [writes EXCEPT ![i] = @ + 1]
  /\ \/ item' = [item EXCEPT ![i] = "done"] /\ ready' = ready + 1 /\ UNCHANGED <<ended, failed, cut>>
     \/ /\ first[i] /\ item' = [item EXCEPT ![i] = "helps"]
        /\ UNCHANGED <<ended, failed, cut, ready>>
     \/ /\ item' = [item EXCEPT ![i] = "fails"]
        /\ UNCHANGED <<ended, failed, cut, ready>>
     \/ /\ ended # "no" \* the function returns the error of the context
        /\ item' = [item EXCEPT ![i] = "cut"] /\ NoteCut
        /\ ready' = ready + (IF All THEN 1 ELSE 0)
        /\ UNCHANGED <<ended, failed>>
  /\ UNCHANGED <<next, count, first, opener, given, fresh, returned>>

\* startAll: one more worker, if items remain. The number of CPUs is not in the model:
\* the loop can stop at any time.
Help(i) ==
  /\ item[i] = "helps" /\ next < N
  /\ count' = count + 1
  /\ IF count + 1 < Highest \/ Mistake = "no count"
       THEN item' = [item EXCEPT ![i] = "gives"] /\ UNCHANGED ready
       ELSE item' = [item EXCEPT ![i] = "done"] /\ ready' = ready + 1
  /\ UNCHANGED <<next, ended, first, writes, failed, cut, opener, given, fresh, returned>>

HelpSpawn(i) ==
  /\ item[i] = "gives"
  /\ item' = [item EXCEPT ![i] = "helps"]
  /\ IF ended # "no" THEN UNCHANGED given ELSE Workers < Limit /\ given' = given + 1
  /\ UNCHANGED <<next, count, ended, first, writes, failed, cut, opener, fresh, ready, returned>>

HelpEnds(i) ==
  /\ item[i] = "helps"
  /\ item' = [item EXCEPT ![i] = "done"] /\ ready' = ready + 1
  /\ UNCHANGED <<next, count, ended, first, writes, failed, cut, opener, given, fresh, returned>>

\* Group.Fail. The worker of a Map has ended. That of a MapAll takes the next item. If
\* the call has ended it with runtime.Goexit, replace starts another one.
Fail(i) ==
  /\ item[i] = "fails"
  /\ item' = [item EXCEPT ![i] = "failed"]
  /\ failed' = TRUE
  /\ \/ ended' = (IF ended = "no" THEN "failure" ELSE ended) /\ NoteCut
     \/ All /\ UNCHANGED ended /\ NoteCut
  /\ IF All THEN \/ ready' = ready + 1 /\ UNCHANGED given
                 \/ given' = given + 1 /\ UNCHANGED ready
            ELSE UNCHANGED <<given, ready>>
  /\ UNCHANGED <<next, count, first, writes, opener, fresh, returned>>

\* The parent context ends, possibly after a failure has ended the group.
Cancel ==
  /\ MayCancel
  /\ ended' = (IF ended = "no" THEN "parent" ELSE ended)
  /\ UNCHANGED <<next, count, item, first, writes, failed, cut, opener, given, fresh, ready, returned>>

Return ==
  /\ ~returned /\ returned' = TRUE
  /\ Workers = 0
  \* MapAll looks for items that no worker took. Nobody else may know that they were cut.
  /\ IF All /\ ended = "parent" /\ next < N /\ Mistake # "no sweep" THEN cut' = TRUE ELSE UNCHANGED cut
  /\ UNCHANGED <<next, count, ended, item, first, writes, failed, opener, given, fresh, ready>>

Program ==
  \/ Open \/ Begin \/ Take(TRUE) \/ Take(FALSE)
  \/ \E i \in Items : TakeAgain(i) \/ Look(i) \/ Count(i) \/ Spawn(i) \/ Call(i) \/ End(i) \/ Fail(i)
                      \/ Help(i) \/ HelpSpawn(i) \/ HelpEnds(i)
  \/ Return

Next == Program \/ Cancel
Spec == Init /\ [][Next]_vars /\ WF_vars(Program)

--------------------------------------------------------------------------------
\* The promises.

TypeOK ==
  /\ next \in 0..(N + Limit) /\ count \in 0..(N + Limit)
  /\ ended \in {"no", "parent", "failure"}
  /\ given \in 0..Limit /\ fresh \in 0..Limit /\ ready \in 0..Limit

\* Never more workers than the limit or the items. So a worker that starts another
\* one never waits for a slot.
LimitKept ==
  /\ Workers <= Highest
  /\ \A i \in Items : item[i] \in {"spawns", "gives"} => Workers < Highest

\* Each result has one writer.
OneWriter == \A i \in Items : writes[i] <= 1

\* Without an error, every item has its result.
Complete == returned /\ ~failed /\ ~cut => \A i \in Items : item[i] = "done"

\* Honest cancels: if every item is done, there is no error.
HonestCancel == returned /\ (\A i \in Items : item[i] = "done") => ~failed /\ ~cut

\* If the parent context kept an item from running, the error says so.
CutIsAnError == returned /\ ended = "parent" /\ (\E i \in Items : item[i] = "left") => cut

\* In a MapAll, only the end of the context keeps an item from running.
AllRun == returned /\ All /\ ended = "no" => \A i \in Items : item[i] \in {"done", "failed"}

\* A worker starts another one only if there was an item after its own.
NoUselessWorker == \A i \in Items : item[i] = "spawns" => i < N

\* No item is taken and then started after the end of the context.
NoLateStart ==
  [][\A i \in Items : item[i] = "taken" /\ ended # "no" => item'[i] \in {"taken", "cut"}]_vars

Ends == <>returned
=============================================================================
