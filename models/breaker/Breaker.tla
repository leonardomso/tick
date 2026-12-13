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
\* The model leaves out: FailIf and judge, which only choose the outcome, and OnChange,
\* which has the model Changes.tla.
EXTENDS Integers, FiniteSets

CONSTANTS
  Failures, \* BreakerPolicy.Failures
  Cooldown, \* BreakerPolicy.Cooldown, in ticks of the clock
  Successes, \* BreakerPolicy.Successes
  Loose,    \* TRUE if calls can come from Allow, and then end without a Record
  Calls,    \* how many calls start at most
  Refusals, \* how many calls are refused at most
  Mistake   \* "none", or the name of the mistake in a BrokenX.cfg

Epochs == 0..(3 * Calls)

VARIABLES
  state,    \* Breaker.state: "closed", "open" or "trial"
  failures, \* Breaker.failures
  epoch,    \* Breaker.epoch
  left,     \* the time until Breaker.until, or 0 if it has passed
  busy,     \* Breaker.busy: a trial has the only place
  loose,    \* Breaker.loose: this trial came from Allow
  wins,     \* Breaker.wins
  calls,    \* how many calls have started
  refused,  \* how many calls were refused
  \* The next ones do not exist in the code. The properties use them, so that
  \* they do not depend on the epoch that they check.
  fresh,    \* for each epoch, the running calls that started in this state
  old,      \* for each epoch, the running calls that started before this state
  row,      \* the failures since the last success, of calls that count
  trials,   \* the epochs of the trials for which the breaker waits or has waited
  good,     \* the trials that succeeded since the breaker opened
  stale     \* TRUE if the last step was the end of an old call

slot    == <<busy, loose, wins>>
breaker == <<state, failures, epoch, left, slot>>
vars == <<breaker, calls, refused, fresh, old, row, trials, good, stale>>

None == [e \in Epochs |-> 0]

Init ==
  /\ state = "closed" /\ failures = 0 /\ epoch = 0 /\ left = 0
  /\ busy = FALSE /\ loose = FALSE /\ wins = 0 /\ good = 0
  /\ calls = 0 /\ refused = 0
  /\ fresh = None /\ old = None /\ row = 0 /\ trials = {} /\ stale = FALSE

\* All calls that run started before the new state.
Age(f, o) == old' = [e \in Epochs |-> o[e] + f[e]]

Tick ==
  /\ left > 0 /\ left' = left - 1 /\ stale' = FALSE
  /\ UNCHANGED <<state, failures, epoch, slot, calls, refused, fresh, old, row, trials, good>>

\* admit, while the breaker is closed
Admit ==
  /\ state = "closed" \/ (Mistake = "never refuses" /\ state = "open")
  /\ calls < Calls /\ calls' = calls + 1
  /\ fresh' = [fresh EXCEPT ![epoch] = @ + 1] /\ stale' = FALSE
  /\ UNCHANGED <<breaker, refused, old, row, trials, good>>

\* A trial of Allow got no result within the cooldown, so the breaker stops waiting for it.
GivenUp == busy /\ loose /\ left = 0

\* admit, after the cooldown, or after another trial: this call is the trial. l says that
\* it came from Allow.
Trial(l) ==
  /\ l => Loose
  /\ \/ state = "open" /\ (left = 0 \/ Mistake = "early trial")
     \/ state = "trial" /\ (~busy \/ GivenUp \/ Mistake = "two trials")
  /\ calls < Calls /\ calls' = calls + 1
  /\ state' = "trial" /\ epoch' = epoch + 1
  /\ busy' = TRUE /\ loose' = l /\ left' = IF l THEN Cooldown ELSE 0
  /\ wins' = IF state = "open" THEN 0 ELSE wins
  /\ good' = IF state = "open" THEN 0 ELSE good
  /\ Age(fresh, old) /\ fresh' = [None EXCEPT ![epoch + 1] = 1] /\ stale' = FALSE
  /\ trials' = (IF GivenUp THEN trials \ {epoch} ELSE trials) \cup {epoch + 1}
  /\ UNCHANGED <<failures, refused, row>>

\* admit, when it returns false
Refuse ==
  /\ (state = "open" /\ left > 0) \/ (state = "trial" /\ busy /\ ~GivenUp)
  /\ refused < Refusals /\ refused' = refused + 1 /\ stale' = FALSE
  /\ UNCHANGED <<breaker, calls, fresh, old, row, trials, good>>

\* settle, when the breaker changed after the call started
SettleOld(e) ==
  /\ e /= epoch /\ Mistake /= "old result"
  /\ UNCHANGED <<breaker, calls, refused, row, trials, good>>

\* A call of Allow ends, and nobody calls Record.
Forget(e) ==
  /\ Loose /\ stale' = FALSE
  /\ \/ /\ fresh[e] > 0 /\ (e \in trials => loose)
        /\ fresh' = [fresh EXCEPT ![e] = @ - 1] /\ UNCHANGED old
     \/ /\ old[e] > 0 /\ old' = [old EXCEPT ![e] = @ - 1] /\ UNCHANGED fresh
  /\ UNCHANGED <<breaker, calls, refused, row, trials, good>>

\* trip, inside settle
Trip(e) == state' = "open" /\ left' = Cooldown /\ epoch' = IF Mistake = "same epoch" THEN e ELSE e + 1

\* settle, for a call of the closed breaker
SettleClosed(e, o) ==
  /\ e = epoch \/ Mistake = "old result"
  /\ state = "closed"
  /\ CASE o = "succeeded" ->
            /\ failures' = IF Mistake = "no reset" THEN failures ELSE 0
            /\ UNCHANGED <<state, epoch, left, slot>>
       [] o = "failed" ->
            /\ failures' = failures + 1
            /\ IF failures + 1 >= Failures THEN Trip(epoch) ELSE UNCHANGED <<state, epoch, left>>
            /\ UNCHANGED slot
       [] o = "ignored" -> UNCHANGED breaker
  /\ row' = CASE o = "succeeded" -> 0 [] o = "failed" -> row + 1 [] o = "ignored" -> row
  /\ UNCHANGED <<calls, refused, trials, good>>

\* settle, for the trial. After "ignored", or a success that is not the last one that the
\* breaker needs, the next call is the trial.
SettleTrial(e, o) ==
  /\ e = epoch \/ Mistake = "old result"
  /\ state = "trial"
  /\ good' = IF o = "succeeded" THEN good + 1 ELSE good
  /\ IF Mistake = "lost trial" /\ o = "ignored" THEN UNCHANGED <<breaker, row>> ELSE
     /\ busy' = FALSE /\ loose' = FALSE
     /\ CASE o = "succeeded" /\ (wins + 1 >= Successes \/ Mistake = "one is enough") ->
               /\ state' = "closed" /\ failures' = 0 /\ epoch' = epoch + 1 /\ row' = 0
               /\ left' = 0 /\ wins' = 0
          [] o = "succeeded" /\ ~(wins + 1 >= Successes \/ Mistake = "one is enough") ->
               /\ wins' = wins + 1 /\ epoch' = epoch + 1 /\ left' = 0
               /\ UNCHANGED <<state, failures, row>>
          [] o = "failed"  -> Trip(epoch + 1) /\ wins' = 0 /\ UNCHANGED <<failures, row>>
          [] o = "ignored" -> epoch' = epoch + 1 /\ left' = 0 /\ UNCHANGED <<state, failures, row, wins>>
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

SettleAny == \E e \in Epochs : Forget(e) \/ \E o \in Outcomes : Settle(e, o)
TrialAny  == \E l \in BOOLEAN : Trial(l)

Next ==
  \/ Tick \/ Admit \/ Refuse
  \/ \E l \in BOOLEAN : Trial(l)
  \/ \E e \in Epochs : Forget(e) \/ \E o \in Outcomes : Settle(e, o)

\* The fairness says: time passes, each call ends, and new calls come while
\* there are some left.
Spec == Init /\ [][Next]_vars /\ WF_vars(Tick) /\ WF_vars(TrialAny) /\ WF_vars(SettleAny)

TypeOK ==
  /\ state \in {"closed", "open", "trial"}
  /\ failures \in 0..Failures /\ epoch \in Epochs /\ left \in 0..Cooldown
  /\ busy \in BOOLEAN /\ loose \in BOOLEAN /\ (loose => busy) /\ (busy => state = "trial")
  /\ wins \in 0..(Successes - 1) /\ (wins > 0 => state = "trial")
  /\ calls \in 0..Calls /\ refused \in 0..Refusals
  /\ fresh \in [Epochs -> 0..Calls] /\ old \in [Epochs -> 0..Calls]

\* ---- the promises ----

\* At most one trial runs, without those that the breaker has given up.
Running(e) == fresh[e] + old[e]
OneTrial == Cardinality({e \in trials : Running(e) > 0}) <= 1

\* While a trial runs, it is the only call of its state. And the place of the trial never
\* outlives its call, or the breaker would refuse all calls without end. Only a call of
\* Allow can leave without a word.
TrialIsAlone == state = "trial" =>
  IF busy THEN fresh = [None EXCEPT ![epoch] = 1] \/ (loose /\ fresh = None) ELSE fresh = None

\* No call runs in the state "open".
OpenRunsNothing == state = "open" => fresh = None

\* The breaker counts only failures in a row, and opens at the limit.
CountsInARow == state = "closed" => failures = row /\ failures < Failures

\* The end of a call that started before the last change changes nothing.
OldChangesNothing == [][stale' => UNCHANGED breaker]_vars

\* The epoch tells old calls from new ones.
EpochIsExact == \A e \in Epochs : (fresh[e] > 0 => e = epoch) /\ (old[e] > 0 => e < epoch)

\* The breaker opens only after enough failures or a trial that did not succeed.
\* It leaves "open" only for a trial after the cooldown.
LegalSteps == [][state' /= state =>
    \/ state = "closed" /\ state' = "open" /\ row' >= Failures /\ left' = Cooldown
    \/ state = "open"   /\ state' = "trial" /\ left = 0
    \/ state = "trial"  /\ state' = "open" /\ left' = Cooldown
    \/ state = "trial"  /\ state' = "closed" /\ good' >= Successes]_vars

\* A trial takes the place of another one only after the cooldown, and only if that one
\* came from Allow.
TrialKeepsPlace == [][busy /\ busy' /\ epoch' /= epoch => loose /\ left = 0]_vars

\* A trial ends or is given up, and the breaker stays neither open nor in trial while there
\* are calls.
Recovers ==
  /\ busy ~> (~busy \/ GivenUp)
  /\ (state = "trial") ~> (state /= "trial" \/ calls = Calls)
  /\ (state = "open") ~> (state /= "open" \/ calls = Calls)
=============================================================================
