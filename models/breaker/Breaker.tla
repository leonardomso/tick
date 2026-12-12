------------------------------- MODULE Breaker -------------------------------
\* guard.Breaker in guard/breaker.go. Each action that changes the breaker is
\* one critical section of Breaker.mu.
\*
\* While the breaker is closed and counts no failure, Admit and the Settle of a call
\* that did not fail only read Breaker.calm, without the lock. Both change nothing
\* in that state, and one read of calm proves the state and the epoch. The other
\* steps store calm once, under the lock, and take effect at that moment. So each
\* step is still one action. The recorded runs check this too.
\*
\* Calls have no name, because the breaker cannot tell them apart. It knows only
\* the epoch that admit gave to each call.
\*
\* Checked with everystate 0.4.10, with all invariants and properties:
\*   Failures  Cooldown  Calls   distinct states
\*      2         2         8              5,379    Breaker.cfg
\*      3         2        17          2,187,932    LargeBreaker.cfg
\*      2         3        14            691,389
\*      1         1        16          9,624,939
\*      4         2        22         34,224,294    without Recovers
\*      4         3        30    -simulate num=300 with 40 seeds, without Recovers
\*
\* The model leaves out: FailIf and judge, which only choose the outcome.
EXTENDS Integers, FiniteSets

CONSTANTS
  Failures, \* BreakerPolicy.Failures
  Cooldown, \* BreakerPolicy.Cooldown, in ticks of the clock
  Calls,    \* how many calls start at most
  Refusals, \* how many calls are refused at most
  Mistake   \* "none", or the name of the mistake in a BrokenX.cfg

Epochs == 0..(3 * Calls)

VARIABLES
  state,    \* Breaker.state: "closed", "open" or "trial"
  failures, \* Breaker.failures
  epoch,    \* Breaker.epoch
  left,     \* the time until Breaker.until, or 0 if it has passed
  calls,    \* how many calls have started
  refused,  \* how many calls were refused
  \* The next ones do not exist in the code. The properties use them, so that
  \* they do not depend on the epoch that they check.
  fresh,    \* for each epoch, the running calls that started in this state
  old,      \* for each epoch, the running calls that started before this state
  row,      \* the failures since the last success, of calls that count
  trials,   \* the epochs of the trials
  stale     \* TRUE if the last step was the end of an old call

breaker == <<state, failures, epoch, left>>
vars == <<breaker, calls, refused, fresh, old, row, trials, stale>>

None == [e \in Epochs |-> 0]

Init ==
  /\ state = "closed" /\ failures = 0 /\ epoch = 0 /\ left = 0
  /\ calls = 0 /\ refused = 0
  /\ fresh = None /\ old = None /\ row = 0 /\ trials = {} /\ stale = FALSE

\* All calls that run started before the new state.
Age(f, o) == old' = [e \in Epochs |-> o[e] + f[e]]

Tick ==
  /\ left > 0 /\ left' = left - 1 /\ stale' = FALSE
  /\ UNCHANGED <<state, failures, epoch, calls, refused, fresh, old, row, trials>>

\* admit, while the breaker is closed
Admit ==
  /\ state = "closed" \/ (Mistake = "never refuses" /\ state = "open")
  /\ calls < Calls /\ calls' = calls + 1
  /\ fresh' = [fresh EXCEPT ![epoch] = @ + 1] /\ stale' = FALSE
  /\ UNCHANGED <<breaker, refused, old, row, trials>>

\* admit, after the cooldown: this call is the trial
Trial ==
  /\ state = "open" \/ (Mistake = "two trials" /\ state = "trial")
  /\ left = 0 \/ Mistake = "early trial"
  /\ calls < Calls /\ calls' = calls + 1
  /\ state' = "trial" /\ epoch' = epoch + 1
  /\ Age(fresh, old) /\ fresh' = [None EXCEPT ![epoch + 1] = 1] /\ stale' = FALSE
  /\ trials' = trials \cup {epoch + 1}
  /\ UNCHANGED <<failures, left, refused, row>>

\* admit, when it returns false
Refuse ==
  /\ (state = "open" /\ left > 0) \/ state = "trial"
  /\ refused < Refusals /\ refused' = refused + 1 /\ stale' = FALSE
  /\ UNCHANGED <<breaker, calls, fresh, old, row, trials>>

\* settle, when the breaker changed after the call started
SettleOld(e) ==
  /\ e /= epoch /\ Mistake /= "old result"
  /\ UNCHANGED <<breaker, calls, refused, row, trials>>

\* trip, inside settle
Trip(e) == state' = "open" /\ left' = Cooldown /\ epoch' = IF Mistake = "same epoch" THEN e ELSE e + 1

\* settle, for a call of the closed breaker
SettleClosed(e, o) ==
  /\ e = epoch \/ Mistake = "old result"
  /\ state = "closed"
  /\ CASE o = "succeeded" ->
            /\ failures' = IF Mistake = "no reset" THEN failures ELSE 0
            /\ UNCHANGED <<state, epoch, left>>
       [] o = "failed" ->
            /\ failures' = failures + 1
            /\ IF failures + 1 >= Failures THEN Trip(epoch) ELSE UNCHANGED <<state, epoch, left>>
       [] o = "ignored" -> UNCHANGED breaker
  /\ row' = CASE o = "succeeded" -> 0 [] o = "failed" -> row + 1 [] o = "ignored" -> row
  /\ UNCHANGED <<calls, refused, trials>>

\* settle, for the trial. After "ignored", the next call is the trial, because
\* the cooldown has ended.
SettleTrial(e, o) ==
  /\ e = epoch \/ Mistake = "old result"
  /\ state = "trial"
  /\ IF Mistake = "lost trial" /\ o = "ignored" THEN UNCHANGED <<breaker, row>> ELSE
     CASE o = "succeeded" -> state' = "closed" /\ failures' = 0 /\ epoch' = epoch + 1 /\ row' = 0 /\ UNCHANGED left
       [] o = "failed"    -> Trip(epoch + 1) /\ UNCHANGED <<failures, row>>
       [] o = "ignored"   -> state' = "open" /\ epoch' = epoch + 1 /\ UNCHANGED <<failures, left, row>>
  /\ UNCHANGED <<calls, refused, trials>>

\* A call ends, and settle runs. "failed" is also a panic or runtime.Goexit.
\* "ignored" is a cancel, or a call that never ran.
Outcomes == {"succeeded", "failed", "ignored"}
Settle(e, o) ==
  /\ fresh[e] + old[e] > 0
  /\ SettleOld(e) \/ SettleClosed(e, o) \/ SettleTrial(e, o)
  /\ \/ /\ fresh[e] > 0 /\ stale' = FALSE
        /\ LET f == [fresh EXCEPT ![e] = @ - 1] IN
           IF state' = state THEN fresh' = f /\ UNCHANGED old ELSE fresh' = None /\ Age(f, old)
     \/ /\ old[e] > 0 /\ stale' = TRUE
        /\ LET o2 == [old EXCEPT ![e] = @ - 1] IN
           IF state' = state THEN old' = o2 /\ UNCHANGED fresh ELSE fresh' = None /\ Age(fresh, o2)

SettleAny == \E e \in Epochs, o \in Outcomes : Settle(e, o)

Next == Tick \/ Admit \/ Trial \/ Refuse \/ \E e \in Epochs, o \in Outcomes : Settle(e, o)

\* The fairness says: time passes, each call ends, and new calls come while
\* there are some left.
Spec == Init /\ [][Next]_vars /\ WF_vars(Tick) /\ WF_vars(Trial) /\ WF_vars(SettleAny)

TypeOK ==
  /\ state \in {"closed", "open", "trial"}
  /\ failures \in 0..Failures /\ epoch \in Epochs /\ left \in 0..Cooldown
  /\ calls \in 0..Calls /\ refused \in 0..Refusals
  /\ fresh \in [Epochs -> 0..Calls] /\ old \in [Epochs -> 0..Calls]

\* ---- the promises ----

\* At most one trial runs.
Running(e) == fresh[e] + old[e]
OneTrial == Cardinality({e \in trials : Running(e) > 0}) <= 1

\* While a trial runs, it is the only call of its state. And the state "trial"
\* never outlives its call, or the breaker would refuse all calls without end.
TrialIsAlone == state = "trial" => fresh = [None EXCEPT ![epoch] = 1]

\* No call runs in the state "open".
OpenRunsNothing == state = "open" => fresh = None

\* The breaker counts only failures in a row, and opens at the limit.
CountsInARow == state = "closed" => failures = row /\ failures < Failures

\* The end of a call that started before the last change changes nothing.
OldChangesNothing == [][stale' => UNCHANGED <<state, failures, epoch, left>>]_vars

\* The epoch tells old calls from new ones.
EpochIsExact == \A e \in Epochs : (fresh[e] > 0 => e = epoch) /\ (old[e] > 0 => e < epoch)

\* The breaker opens only after enough failures or a trial that did not succeed.
\* It leaves "open" only for a trial after the cooldown.
LegalSteps == [][state' /= state =>
    \/ state = "closed" /\ state' = "open" /\ row' >= Failures /\ left' = Cooldown
    \/ state = "open"   /\ state' = "trial" /\ left = 0
    \/ state = "trial"  /\ state' \in {"open", "closed"}]_vars

\* A trial ends, and the breaker does not stay open while there are calls.
Recovers ==
  /\ (state = "trial") ~> (state /= "trial")
  /\ (state = "open") ~> (state /= "open" \/ calls = Calls)
=============================================================================
