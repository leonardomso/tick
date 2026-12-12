package guard

import "github.com/leonardomso/tick/internal/trace"

// This file records the steps of models/breaker and models/ratelimit. A normal
// build has nothing of it. The contest records those of models/hedge.

// String is the name of the state in models/breaker.
func (s breakerState) String() string { return [...]string{"closed", "open", "trial"}[s] }

// String is the name of the outcome in models/breaker.
func (o breakerOutcome) String() string { return [...]string{"failed", "succeeded", "ignored"}[o] }

// trace records a step of models/breaker. The caller holds b.mu.
func (b *Breaker) trace(action string) {
	if trace.On {
		trace.Step(b, action, b.traceState())
	}
}

// traceSettle records a settle. The caller holds b.mu, and done comes from
// [trace.Order].
func (b *Breaker) traceSettle(done func(), epoch uint64, outcome breakerOutcome) {
	if trace.On {
		trace.Step(b, "Settle", b.traceState(), epoch, outcome.String())
		done()
	}
}

// traceCalm records a step that only read b.calm, and found the epoch now. epoch and
// outcome are those of a Settle. done comes from [trace.Order].
func (b *Breaker) traceCalm(done func(), now uint64, action string, epoch uint64, outcome breakerOutcome) {
	if trace.On {
		state := trace.State{"state": breakerClosed.String(), "failures": 0, "epoch": now}
		if action == "Settle" {
			trace.Step(b, action, state, epoch, outcome.String())
		} else {
			trace.Step(b, action, state)
		}
		done()
	}
}

func (b *Breaker) traceState() trace.State {
	return trace.State{"state": b.state.String(), "failures": b.failures, "epoch": b.epoch}
}

// trace records a step of models/ratelimit. w is nil if the caller does not
// wait, and now is -1 if the step does not look at the clock. The caller holds
// r.mu.
func (r *RateLimiter) trace(action string, now int64, w *waiter) {
	if trace.On {
		if w == nil {
			w = &waiter{}
		}
		state := trace.State{"base": r.base, "n": r.n}
		if now >= 0 {
			state["now"] = now
		}
		trace.Step(r, action, state, trace.Name("c", w))
	}
}
