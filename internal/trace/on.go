//go:build ticktrace

package trace

import (
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
)

// On reports whether the build records steps.
const On = true

// Event is one step. Its JSON is what everystate conform reads.
type Event struct {
	Object any    `json:"-"`
	Action string `json:"action,omitempty"`
	Params []any  `json:"params,omitempty"`
	State  State  `json:"state,omitempty"`
}

var (
	mu     sync.Mutex
	active bool
	events []Event
	names  map[any]string
	counts map[string]int
)

// Step records that object took the step action of its model, with params. Call
// it where the step takes effect, if possible under the same lock.
func Step(object any, action string, state State, params ...any) {
	mu.Lock()
	defer mu.Unlock()
	if active {
		events = append(events, Event{object, action, params, state})
	}
}

// Name gives key, such as a pointer to a task, a short name. The first key with
// a prefix is prefix1, the next one prefix2. Use these names in the model.
func Name(prefix string, key any) string {
	mu.Lock()
	defer mu.Unlock()
	if !active {
		return ""
	}
	if name, ok := names[key]; ok {
		return name
	}
	counts[prefix]++
	names[key] = fmt.Sprint(prefix, counts[prefix])
	return names[key]
}

var order sync.Mutex

// Order makes the code until the call of done one step, also for code
// without a lock. Without it, two atomic operations could be recorded in the
// wrong order. Use it only for code that the model treats as one step, and that
// does not wait.
func Order() (done func()) {
	order.Lock()
	return order.Unlock
}

// Record runs f and returns the steps that happened during it, in their order.
// Two calls must not overlap.
func Record(f func()) []Event {
	mu.Lock()
	active, events, names, counts = true, nil, map[any]string{}, map[string]int{}
	mu.Unlock()
	f()
	mu.Lock()
	defer mu.Unlock()
	active = false
	return slices.Clone(events)
}

var pause atomic.Pointer[func()]

// Pause runs the function of [PauseWith]. Call it, without a lock, at a place where a test
// must hold a goroutine.
func Pause() {
	if f := pause.Load(); f != nil {
		(*f)()
	}
}

// PauseWith makes each call of [Pause] run f, until the returned function is called.
func PauseWith(f func()) (restore func()) {
	old := pause.Swap(&f)
	return func() { pause.Store(old) }
}
