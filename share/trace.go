package share

import (
	"strconv"
	"strings"

	"github.com/leonardomso/tick/internal/trace"
)

// This file records the steps of models/share. A normal build calls none of it.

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

func traceDo(d *int) int { return traceNumber("d", d) }

func (s *Share[K, T]) traceKey(key K) int {
	return traceNumber("k", struct{ share, key any }{s, key})
}

// traceJoin records that a Do, with the name d, has joined c. s.mu is held.
func (s *Share[K, T]) traceJoin(action string, caller *node, key K, c *call[T], d *int) {
	trace.Step(s, action, trace.State{
		"do": traceAt(traceDo(d), trace.State{"on": traceCall(&c.node)}),
	}, traceCall(caller), s.traceKey(key))
}

// traceKept is the call that a new caller of key joins. s.mu is held.
func (s *Share[K, T]) traceKept(key K) trace.State {
	kept := 0
	if c := s.calls[key]; c != nil {
		kept = traceCall(&c.node)
	}
	return traceAt(s.traceKey(key), kept)
}

// traceLeave records that a Do has left c. s.mu is held.
func (s *Share[K, T]) traceLeave(key K, c *call[T], d *int) {
	trace.Step(s, "Leave", trace.State{
		"calls": s.traceKept(key),
		"call":  traceAt(traceCall(&c.node), trace.State{"callers": c.callers}),
	}, traceDo(d))
}

// traceCycle records a join that returns ErrCycle.
func (s *Share[K, T]) traceCycle(caller *node, key K) {
	trace.Step(s, "Cycle", nil, traceCall(caller), s.traceKey(key))
}

// traceTake records that Do has received from done. left says that it does not
// return the result of the call.
func (s *Share[K, T]) traceTake(d *int, left bool) {
	result := "result"
	if left {
		result = "left"
	}
	trace.Step(s, "Take", nil, traceDo(d), result)
}

// traceForget records a forget. s.mu is held.
func (s *Share[K, T]) traceForget(key K, c *call[T]) {
	trace.Step(s, "Forget", trace.State{"calls": s.traceKept(key)}, traceCall(&c.node))
}

// traceRun records a step of the goroutine of c.
func (s *Share[K, T]) traceRun(action string, c *call[T], params ...any) {
	trace.Step(s, action, nil, append([]any{traceCall(&c.node)}, params...)...)
}

// traceUnwait records that n waits for target once less. graph is held.
func (n *node) traceUnwait(target *node) {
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
