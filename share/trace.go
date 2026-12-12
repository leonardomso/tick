package share

import (
	"strconv"
	"strings"

	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

// This file records the steps of models/share. A normal build has nothing of it.

// traceNumber returns the number that the model gives to key.
func traceNumber(prefix string, key any) int {
	n, _ := strconv.Atoi(strings.TrimPrefix(trace.Name(prefix, key), prefix))
	return n
}

// traceOthers says that a record or a function of the model has more than the
// trace knows.
const traceOthers = "..."

// traceAt is a function of the model of which the trace knows one value.
func traceAt(i int, value any) trace.State {
	if fields, ok := value.(trace.State); ok {
		fields[traceOthers] = 0
	}
	return trace.State{strconv.Itoa(i): value, traceOthers: 0}
}

func traceCall(n *node) int {
	if n == nil {
		return 0
	}
	return traceNumber("c", n)
}

// traceNewDo returns a name for one Do.
func traceNewDo() *int {
	if trace.On {
		return new(int)
	}
	return nil
}

func traceDo(d *int) int { return traceNumber("d", d) }

func (s *Share[K, T]) traceKey(key K) int {
	return traceNumber("k", struct{ share, key any }{s, key})
}

// traceJoin records that a Do, with the name d, has joined c. s.mu is held.
func (s *Share[K, T]) traceJoin(action string, caller *node, key K, c *call[T], d *int) {
	if !trace.On {
		return
	}
	trace.Step(s, action, trace.State{
		"do": traceAt(traceDo(d), trace.State{"on": traceCall(&c.root.node)}),
	}, traceCall(caller), s.traceKey(key))
}

// traceKept is the call that a new caller of key joins. s.mu is held.
func (s *Share[K, T]) traceKept(key K) trace.State {
	kept := 0
	if c := s.calls[key]; c != nil {
		kept = traceCall(&c.root.node)
	}
	return traceAt(s.traceKey(key), kept)
}

// traceLeave records that a Do has left c. s.mu is held.
func (s *Share[K, T]) traceLeave(key K, c *call[T], d *int) {
	if !trace.On {
		return
	}
	trace.Step(s, "Leave", trace.State{
		"calls": s.traceKept(key),
		"call":  traceAt(traceCall(&c.root.node), trace.State{"callers": c.callers}),
	}, traceDo(d))
}

// traceCycle records a join that returns ErrCycle.
func (s *Share[K, T]) traceCycle(caller *node, key K) {
	if !trace.On {
		return
	}
	trace.Step(s, "Cycle", nil, traceCall(caller), s.traceKey(key))
}

// traceTake records that Do has received from done. left says that it does not
// return the result of the call.
func (s *Share[K, T]) traceTake(d *int, left bool) {
	if !trace.On {
		return
	}
	result := "result"
	if left {
		result = "left"
	}
	trace.Step(s, "Take", nil, traceDo(d), result)
}

// traceForget records a forget. s.mu is held.
func (s *Share[K, T]) traceForget(key K, c *call[T]) {
	if !trace.On {
		return
	}
	trace.Step(s, "Forget", trace.State{"calls": s.traceKept(key)}, traceCall(&c.root.node))
}

// traceCancel records that the last caller is about to cancel the call.
func (s *Share[K, T]) traceCancel(d *int) {
	if trace.On {
		trace.Step(s, "Cancel", nil, traceDo(d))
	}
}

// traceFinish records that the function of c has ended.
func (s *Share[K, T]) traceFinish(c *call[T]) {
	if trace.On {
		trace.Step(s, "Finish", nil, traceCall(&c.root.node), core.Echoes(c.ctx, c.err))
	}
}

// traceClose records that c is about to release its callers.
func (s *Share[K, T]) traceClose(c *call[T]) {
	if trace.On {
		trace.Step(s, "Close", nil, traceCall(&c.root.node))
	}
}

// traceUnwait records that n waits for target once less. graph is held.
func (n *node) traceUnwait(target *node) {
	if !trace.On {
		return
	}
	times := 0
	for _, t := range n.waits {
		if t == target {
			times++
		}
	}
	trace.Step(n, "Return", trace.State{
		"waits": traceAt(traceCall(n), traceAt(traceCall(target), times)),
	})
}
