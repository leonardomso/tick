//go:build ticktrace

package pool_test

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
	"github.com/leonardomso/tick/pool"
)

// runs is the number of random runs. Set TICK_CONFORM_RUNS to change it.
func runs() int {
	if n, err := strconv.Atoi(os.Getenv("TICK_CONFORM_RUNS")); err == nil {
		return n
	}
	return 60
}

// TestPoolConforms compares random runs of a pool with models/pool.
func TestPoolConforms(t *testing.T) {
	for i := range runs() {
		seed := rand.Uint64()
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			r := rand.New(rand.NewPCG(seed, 0))
			workers, queue, shutdowns, drains := 1+r.IntN(3), r.IntN(3), r.IntN(3), r.IntN(3)
			kinds := map[string]int{}
			unit := 10 * time.Microsecond
			if i%4 == 1 {
				unit = 150 * time.Millisecond // with the fake clock, so that a sweep comes between the tasks
			}
			run := func() { randomRun(r, unit, workers, queue, 2+r.IntN(5), shutdowns, drains, kinds) }
			steps := trace.Record(func() {
				if i%2 == 0 {
					run() // the scheduler of Go chooses the order
				} else {
					synctest.Test(t, func(*testing.T) { run() }) // the fake clock does
				}
			})
			steps = slices.DeleteFunc(steps, func(e trace.Event) bool { return core.IsLost(e.Object) })
			for i := range steps {
				state := trace.State{"n": i + 1}
				maps.Copy(state, steps[i].State)
				steps[i].State = state
			}
			check.Conforms(t, "pool", steps, "-hidden", "0", "-config", writeConfig(t, workers, queue, shutdowns+1, drains, kinds), "PoolTrace.tla")
		})
	}
}

// pause waits for some units, or not at all.
func pause(n int, unit time.Duration) {
	switch {
	case n < 3:
	case n < 6:
		runtime.Gosched()
	default:
		time.Sleep(time.Duration(n-5) * unit)
	}
}

// kindOf is the first part of the name of a task in the model.
func kindOf(try, cancelable bool, key string) string {
	kind := map[bool]string{true: "try", false: "go"}[try]
	if cancelable {
		kind += "Ctx"
	}
	return kind + key
}

// randomRun counts the tasks of each kind. It always ends with a Shutdown that waits.
func randomRun(r *rand.Rand, unit time.Duration, workers, queue, tasks, shutdowns, drains int, kinds map[string]int) {
	p := pool.New("p", pool.Policy{Workers: workers, Queue: queue})
	var wg sync.WaitGroup
	type number struct{}
	// newContext returns a context that the model calls name, and no other task has.
	newContext := func(name string, i int) context.Context {
		ctx := context.WithValue(context.Background(), number{}, i)
		trace.Name(name, ctx)
		return ctx
	}
	// endLater returns a context that the model calls name, and ends it later.
	endLater := func(action, name string, patience int) context.Context {
		ctx, cancel := context.WithCancel(context.Background())
		called := trace.Name(name, ctx)
		wg.Go(func() {
			pause(patience, unit)
			done := trace.Order()
			cancel()
			trace.Step(p, action, nil, called)
			done()
		})
		return ctx
	}
	for i := range tasks {
		start, length, how, patience := r.IntN(10), r.IntN(12), r.IntN(4), r.IntN(20)
		try, cancelable, key := r.IntN(3) == 0, r.IntN(3) == 0, []string{"", "A", "A", "B"}[r.IntN(4)]
		kind := kindOf(try, cancelable, key)
		kinds[kind]++
		ctx := context.Context(nil)
		if cancelable {
			ctx = endLater("EndContext", kind, patience)
		} else {
			ctx = newContext(kind, i)
		}
		f := func(ctx context.Context) (int, error) {
			pause(length, unit)
			switch how {
			case 0:
				runtime.Goexit()
			case 1:
				return 0, check.ErrBoom
			case 2:
				return 0, context.Cause(ctx)
			}
			return 1, nil
		}
		wg.Go(func() {
			pause(start, unit)
			switch {
			case try && key == "":
				_, _ = p.TryGo(ctx, f)
			case try:
				_, _ = p.TryGoKey(ctx, key, f)
			case key == "":
				_, _ = p.Go(ctx, f).Wait()
			default:
				_, _ = p.GoKey(ctx, key, f).Wait()
			}
		})
	}
	for i := range shutdowns + drains {
		start, patience := r.IntN(40), r.IntN(25)
		end, waits, late := p.Shutdown, "s", "late"
		if i >= shutdowns {
			end, waits, late = p.Drain, "d", "dlate"
		}
		wg.Go(func() {
			pause(start, unit)
			ctx := newContext(waits, -1-i)
			if patience < 15 {
				ctx = endLater("TimeOut", late, patience)
			}
			_ = end(ctx)
		})
	}
	wg.Wait()
	_ = p.Shutdown(newContext("s", tasks))
}

// writeConfig returns the configuration of the model for one run.
func writeConfig(t *testing.T, workers, queue, shutdowns, drains int, kinds map[string]int) string {
	// tasks returns the names of those tasks for which choose reports true.
	tasks := func(choose func(try, cancelable bool, key string) bool) string {
		var all []string
		for _, try := range []bool{false, true} {
			for _, cancelable := range []bool{false, true} {
				for _, key := range []string{"", "A", "B"} {
					if kind := kindOf(try, cancelable, key); choose(try, cancelable, key) {
						for i := range kinds[kind] {
							all = append(all, fmt.Sprint(kind, i+1))
						}
					}
				}
			}
		}
		return "{" + strings.Join(all, ", ") + "}"
	}
	ofKey := func(key string) string { return tasks(func(_, _ bool, k string) bool { return k == key }) }
	calls := make([]string, 0, 2*shutdowns)
	for i := range shutdowns {
		calls = append(calls, fmt.Sprint("s", i+1), fmt.Sprint("late", i+1))
	}
	ofDrain := make([]string, 0, 2*drains)
	for i := range drains {
		ofDrain = append(ofDrain, fmt.Sprint("d", i+1), fmt.Sprint("dlate", i+1))
	}
	calls = append(calls, ofDrain...)
	config := fmt.Sprintf(`SPECIFICATION Spec
CONSTANTS
  Tasks = %s
  Keys = {%s, %s}
  Try = %s
  Cancelable = %s
  Stuck = {}
  Workers = %d
  Queue = %d
  Shutdowns = {%s}
  Drains = {%s}
  Mistake = "none"
INVARIANT Promises
`,
		tasks(func(bool, bool, string) bool { return true }), ofKey("A"), ofKey("B"),
		tasks(func(try, _ bool, _ string) bool { return try }), tasks(func(_, cancelable bool, _ string) bool { return cancelable }),
		workers, queue, strings.Join(calls, ", "), strings.Join(ofDrain, ", "))
	file := filepath.Join(t.TempDir(), "Run.cfg")
	check.Nil(t, os.WriteFile(file, []byte(config), 0o600))
	return file
}
