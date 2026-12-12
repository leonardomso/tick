//go:build ticktrace

package race_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/trace"
)

const modelTasks = 12 // MaxTasks and MaxLimit of models/race/Runs.conf

// raceRun starts a race with random tasks and a random end of its context. It
// records what the caller of Race sees as the last step.
func raceRun(seed uint64) {
	r := rand.New(rand.NewPCG(seed, 1))
	n, limit := 1+r.IntN(modelTasks), 1+r.IntN(modelTasks)
	trace.Step(nil, "", trace.State{"tasks": n, "limit": limit}) // the first state
	var (
		mu      sync.Mutex
		reports = trace.State{}

		returned bool // guarded by trace.Order
	)
	for i := range modelTasks {
		reports[strconv.Itoa(i)] = 0
	}
	ctx := tick.WithHook(context.Background(), &tick.Hook{Panicked: func(_ context.Context, p *tick.PanicError) {
		mu.Lock()
		defer mu.Unlock()
		i, _ := p.Value.(int)
		count, _ := reports[strconv.Itoa(i)].(int)
		reports[strconv.Itoa(i)] = count + 1
	}})
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if r.IntN(2) == 0 {
		stop := time.AfterFunc(time.Duration(r.IntN(50))*time.Microsecond, func() {
			done := trace.Order()
			defer done()
			if !returned {
				cancel()
				trace.Step(nil, "ParentEnd", nil)
			}
		})
		defer stop.Stop()
	}
	tasks := make([]func(context.Context) (int, error), n)
	for i := range tasks {
		wait, out, obeys := time.Duration(r.IntN(50))*time.Microsecond, r.IntN(6), r.IntN(3) == 0
		tasks[i] = func(ctx context.Context) (int, error) {
			if wait > 0 {
				select {
				case <-time.After(wait):
				case <-ctx.Done():
					if obeys {
						return 0, ctx.Err()
					}
				}
			}
			switch out {
			case 0:
				return i, nil
			case 1, 2:
				panic(i)
			case 3:
				runtime.Goexit()
			}
			return 0, check.ErrBoom
		}
	}
	got, err := tick.Race(ctx, tick.Limit(limit), "r", tasks...)

	done := trace.Order()
	defer done()
	returned = true
	result, state := trace.State{"kind": "failed"}, trace.State{"reports": reports}
	if err == nil {
		result["kind"], state["winner"] = "won", got
	} else if p, ok := errors.AsType[*tick.PanicError](err); ok {
		result["kind"], state["fatal"] = "panic", p.Value
	}
	result["canceled"] = errors.Is(err, context.Canceled)
	result["notStarted"] = errors.Is(err, tick.ErrNotStarted)
	state["result"] = result
	trace.Step(nil, "Result", state)
}

func TestRaceConforms(t *testing.T) {
	seen := map[string]int{}
	for range 120 {
		seed := rand.Uint64()
		t.Logf("seed %d", seed)
		steps := trace.Record(func() { raceRun(seed) })
		for _, s := range steps {
			seen[s.Action]++
			if kind, ok := s.State["result"].(trace.State); ok {
				seen[fmt.Sprint("Result ", kind["kind"])]++
			}
		}
		check.Conforms(t, "race", steps, "-config", "Runs.conf", "Race.tla")
	}
	t.Log(seen)
	// A run in which nothing happens would prove nothing.
	for _, action := range []string{
		"Slot", "Begin", "Refuse", "Skip", "End", "Finish", "Report", "Release", "Result won", "Result panic", "Result failed",
	} {
		if seen[action] == 0 {
			t.Errorf("no run has the step %s", action)
		}
	}
}
