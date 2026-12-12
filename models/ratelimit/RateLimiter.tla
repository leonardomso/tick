----------------------------- MODULE RateLimiter -----------------------------
\* guard.RateLimiter in guard/ratelimit.go. Each action with "lock" in its
\* comment is one critical section of RateLimiter.mu.
\*
\* Each caller calls Wait once. Callers arrive in the order of their numbers,
\* which changes nothing, because the limiter does not know the numbers.
\*
\* Checked with everystate 0.4.10, with all invariants and properties:
\*   Callers  Count  Per  Burst  LastTick   distinct states
\*      4       2     3     1       2                 2,229    RateLimiter.cfg
\*      4       2     3     2       3                   703    BurstRateLimiter.cfg
\*      7       1     2     1       8             4,101,357    LargeRateLimiter.cfg
\*      7       3     7     3       8               482,841    LargeBurstRateLimiter.cfg
\*      7       3     2     1       8               821,927
\*      6       2/1, 5/1, 1/7, 3/4 and 4/6, with bursts from 1 to 5
\*      8       2     5     2       8             9,846,978    without Ends
\*     14       3     7     3      25    -simulate num=5000 with 40 seeds, without Ends
\* With a Max that the turns reach, without Ends, because those turns never come:
\*      5       1     8     3       3                 4,165    OverflowRateLimiter.cfg
\*      7       1    15     3       9             1,491,475    LargeOverflowRateLimiter.cfg
\*
\* The model leaves out: a context that ended before Wait, which does not reach
\* the lock.
EXTENDS Integers, Sequences

CONSTANTS
  Callers,   \* how many callers arrive
  Count,     \* count and per of NewRateLimiter. Time is a whole number
  Per,
  Burst,     \* burst of NewRateLimiter
  Deadlines, \* how far away a deadline can be. 0 means no deadline
  LastTick,  \* the clock stops here if nobody has a timer
  Max,       \* math.MaxInt64, where the code stops to count
  Mistake    \* "none", or the name of the mistake in a BrokenX.cfg

Everyone == 1..Callers

VARIABLES
  now,      \* the clock
  base, n,  \* RateLimiter.base and RateLimiter.n
  queue,    \* the callers from RateLimiter.head to RateLimiter.tail
  pc,       \* what each caller does
  wake,     \* the number of values in waiter.wake
  timer,    \* when the timer of a caller fires
  canceled, \* the callers whose context has ended
  starts    \* the time of each start, for the properties

slot == <<base, n>>
vars == <<now, slot, queue, pc, wake, timer, canceled, starts>>

Init ==
  /\ now = 0 /\ base = 0 /\ n = 0 /\ queue = <<>> /\ canceled = {} /\ starts = <<>>
  /\ pc = [c \in Everyone |-> "out"]
  /\ wake = [c \in Everyone |-> 0] /\ timer = [c \in Everyone |-> 0]

\* ---- the arithmetic of the code ----

Add(a, b) == IF a + b > Max THEN Max ELSE IF a + b < -Max THEN -Max ELSE a + b
Least(a, b) == IF a < b THEN a ELSE b

\* at, with span inside
At(b, k, shift) ==
  LET s == k + shift IN
  IF s >= 0 THEN Add(b, Least((s * Per) \div Count, Max))
            ELSE Add(b, -Least(-((s * Per) \div Count), Max))

\* slot and advance
Slot == IF At(base, n, 0) < now THEN <<now, 0>> ELSE slot
Advance(s, k) ==
  LET m == s[2] + k IN
  LET length == (m \div Count) * Per IN
  CASE s[1] + length <= Max -> <<s[1] + length, m % Count>>
    [] s[1] + length > Max /\ Mistake = "overflow" -> <<Max, m % Count>>
    [] s[1] + length > Max /\ Mistake /= "overflow" -> <<s[1], m>>

\* turn, and take, which does both Ready and Take
Turn(ahead) == LET s == Advance(Slot, ahead) IN At(s[1], s[2], -(Burst - 1))
Ready == Turn(0) <= now
Take ==
  /\ LET s == Advance(Slot, 1) IN base' = s[1] /\ n' = s[2]
  /\ starts' = Append(starts, now)

\* ---- the steps ----

Goto(c, where) == pc' = [pc EXCEPT ![c] = where]
Arrives(c) == pc[c] = "out" /\ IF c = 1 THEN TRUE ELSE pc[c - 1] /= "out"

Tick ==
  /\ now + 1 < Max
  /\ now < LastTick \/ \E c \in Everyone : pc[c] = "timing" /\ timer[c] > now
  /\ now' = now + 1
  /\ UNCHANGED <<slot, queue, pc, wake, timer, canceled, starts>>

\* Wait, lock: a free turn, and nobody waits.
Pass(c) ==
  /\ Arrives(c) /\ (queue = <<>> \/ Mistake = "jump") /\ Ready
  /\ Take /\ Goto(c, "started")
  /\ UNCHANGED <<now, queue, wake, timer, canceled>>

\* Wait, lock: the deadline comes before the turn.
Late(d) == d > 0 /\ Turn(Len(queue)) >= now + d
Refuse(c) ==
  /\ Arrives(c) /\ ~(queue = <<>> /\ Ready)
  /\ \E d \in Deadlines : Late(d)
  /\ Goto(c, "refused")
  /\ UNCHANGED <<now, slot, queue, wake, timer, canceled, starts>>

\* Wait, lock: push. The first in the queue does not wait to be woken.
Push(c) ==
  /\ Arrives(c) /\ ~(queue = <<>> /\ Ready)
  /\ \E d \in Deadlines : ~Late(d)
  /\ queue' = Append(queue, c)
  /\ Goto(c, IF queue = <<>> \/ Mistake = "all sleep" THEN "loop" ELSE "waiting")
  /\ UNCHANGED <<now, slot, wake, timer, canceled, starts>>

\* The context of a caller ends, at any moment.
Waits(c) == pc[c] \in {"waiting", "leaving", "loop", "timing"}
Cancel(c) ==
  /\ Waits(c) /\ c \notin canceled /\ canceled' = canceled \cup {c}
  /\ UNCHANGED <<now, slot, queue, pc, wake, timer, starts>>

\* The select of a caller that is not the first. If both are true, it can
\* choose each of them.
Woken(c) ==
  /\ pc[c] = "waiting" /\ wake[c] > 0
  /\ wake' = [wake EXCEPT ![c] = @ - 1] /\ Goto(c, "loop")
  /\ UNCHANGED <<now, slot, queue, timer, canceled, starts>>
SeesCancel(c) ==
  /\ pc[c] = "waiting" /\ c \in canceled /\ Goto(c, "leaving")
  /\ UNCHANGED <<now, slot, queue, wake, timer, canceled, starts>>

\* remove
Without(c) == SelectSeq(queue, LAMBDA other : other /= c)
Remove(c, wakes) ==
  /\ queue' = Without(c)
  /\ wake' = IF Without(c) /= <<>> /\ wakes /\ (Head(queue) = c \/ Mistake = "wakes twice")
             THEN [wake EXCEPT ![Head(Without(c))] = @ + 1] ELSE wake

\* leave, lock
Leave(c) ==
  /\ pc[c] = "leaving" /\ Goto(c, "canceled")
  /\ Remove(c, Mistake /= "no wake")
  /\ IF Mistake = "kept turn" THEN Take ELSE UNCHANGED <<slot, starts>>
  /\ UNCHANGED <<now, timer, canceled>>

\* The loop of the first caller, lock: its context has ended.
GiveUp(c) ==
  /\ pc[c] = "loop" /\ c \in canceled /\ Goto(c, "canceled") /\ Remove(c, TRUE)
  /\ UNCHANGED <<now, slot, timer, canceled, starts>>

\* The loop, lock: it is the turn of the caller.
Start(c) ==
  /\ pc[c] = "loop" /\ c \notin canceled /\ Ready
  /\ Take /\ Goto(c, "started") /\ Remove(c, TRUE)
  /\ UNCHANGED <<now, timer, canceled>>

\* The loop, lock: set the timer.
Sleep(c) ==
  /\ pc[c] = "loop" /\ c \notin canceled /\ ~Ready
  /\ timer' = [timer EXCEPT ![c] = IF Mistake = "late turn" THEN Turn(0) + 1 ELSE Turn(0)] /\ Goto(c, "timing")
  /\ UNCHANGED <<now, slot, queue, wake, canceled, starts>>

\* The timer fires, or the context ends.
Ring(c) ==
  /\ pc[c] = "timing" /\ (now >= timer[c] \/ c \in canceled) /\ Goto(c, "loop")
  /\ timer' = [timer EXCEPT ![c] = 0]
  /\ UNCHANGED <<now, slot, queue, wake, canceled, starts>>

Arrive(c) == Pass(c) \/ Refuse(c) \/ Push(c)
Run(c) == Woken(c) \/ SeesCancel(c) \/ Leave(c) \/ GiveUp(c) \/ Start(c) \/ Sleep(c) \/ Ring(c)
Next == Tick \/ \E c \in Everyone : Arrive(c) \/ Cancel(c) \/ Run(c)

\* The fairness says: time passes, and each goroutine runs. Nobody has to cancel.
Spec == Init /\ [][Next]_vars /\ WF_vars(Tick) /\ \A c \in Everyone : WF_vars(Run(c))

TypeOK ==
  /\ now \in 0..Max /\ base \in 0..Max /\ n \in Nat
  /\ pc \in [Everyone -> {"out", "waiting", "leaving", "loop", "timing", "started", "refused", "canceled"}]
  /\ \A i \in 1..Len(queue) : Waits(queue[i])
  /\ \A c \in Everyone : Waits(c) => \E i \in 1..Len(queue) : queue[i] = c

\* ---- the promises ----

\* After the start i, the start j comes too early at time t: they and the starts
\* between them are more than the burst and the rate allow.
TooEarly(i, j, t) == (j - i + 1 - Burst) * Per >= Count * (t - starts[i] + 1)

Rate == \A i, j \in 1..Len(starts) : i < j => ~TooEarly(i, j, starts[j])

\* What Rate means for one period: at most Count starts, and Burst - 1 more.
InOnePeriod == \A i \in 1..Len(starts) : i + Count + Burst - 1 <= Len(starts) =>
                 starts[i + Count + Burst - 1] - starts[i] >= Per

\* No caller waits longer than the rate asks for: one tick before its timer, it
\* would be too early.
Earliest == \A c \in Everyone : pc[c] = "timing" =>
  timer[c] = Max \/ \E i \in 1..Len(starts) : TooEarly(i, Len(starts) + 1, timer[c] - 1)

\* A caller starts only after all that came before it have started or left.
InOrder == \A c \in Everyone : pc[c] = "started" => \A b \in 1..(c - 1) : ~Waits(b)

OnlyFirstHasTimer == \A c \in Everyone : pc[c] = "timing" => Head(queue) = c

\* The first caller runs, or a value waits for it. So no wake is lost.
FirstIsAwake == queue /= <<>> => pc[Head(queue)] /= "waiting" \/ wake[Head(queue)] = 1

\* remove sends while it holds the lock, so the channel must have room.
WakeHasRoom == \A c \in Everyone : wake[c] <= 1

\* Only a start uses a turn. A caller that is refused or canceled uses none.
OnlyStartsUseTurns == [][slot' /= slot => Len(starts') = Len(starts) + 1 /\
                          \E c \in Everyone : pc[c] /= "started" /\ pc'[c] = "started"]_vars

Ends == \A c \in Everyone : Waits(c) ~> ~Waits(c)
=============================================================================
