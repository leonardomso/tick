//go:build ticktrace

package group_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/group"
	"github.com/leonardomso/tick/internal/trace"
)

// cancelStep ends ctx as one step of the models.
func cancelStep(cancel context.CancelFunc, name string) {
	done := trace.Order()
	defer done()
	cancel()
	trace.Step(nil, name, nil)
}

// randomEnd yields a few times, and then ends in a random way.
func randomEnd(r *rand.Rand) (int, error) {
	for range r.IntN(3) {
		runtime.Gosched()
	}
	switch r.IntN(8) {
	case 0:
		return 0, check.ErrBoom
	case 1:
		panic("p")
	case 2:
		runtime.Goexit()
	}
	return 0, nil
}

// randomGroup starts at most calls tasks, from the body and from other tasks, and
// ends the context at a random time.
func randomGroup(t *testing.T, seed uint64, limit, calls int, all bool) {
	r := rand.New(rand.NewPCG(seed, 0))
	// Every task has its own source, so that they do not share one.
	source := func() *rand.Rand { return rand.New(rand.NewPCG(r.Uint64(), 0)) }
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if early := r.IntN(6); early < 2 {
		yields := r.IntN(8)
		go func() {
			for range yields {
				runtime.Gosched()
			}
			cancelStep(cancel, "Cancel")
		}()
	} else {
		// The clock moves only when all is blocked: a full group that waits for itself.
		time.AfterFunc(time.Second, func() { cancelStep(cancel, "Cancel") })
	}
	run := tick.Run[int]
	if all {
		run = tick.RunAll[int]
	}
	_, _ = run(ctx, tick.Limit(limit), func(g *tick.Group) (int, error) {
		for calls > 0 {
			calls--
			inner := min(calls, r.IntN(5)/2)
			calls -= inner
			own := source()
			sources := []*rand.Rand{source(), source()}
			g.Go("outer", func(context.Context) (int, error) {
				for i := range inner {
					g.Go("inner", func(context.Context) (int, error) { return randomEnd(sources[i]) })
				}
				return randomEnd(own)
			})
		}
		n, err := 0, error(nil)
		if own := source(); own.IntN(3) == 0 {
			n, err = randomEnd(own)
		}
		return n, err
	})
}

// addWaits adds the end of the last select of submit, which Go does not record
// because it waits. A worker got the task, or else the caller gave up. Nobody can
// see which step of another goroutine came first. So the step goes before the first
// one that shows it.
func addWaits(steps []trace.Event) []trace.Event {
	end := map[any]string{} // of each task that waits
	started := map[any]bool{}
	for _, s := range steps {
		if s.Action == "Start" {
			started[s.Params[0]] = true
		}
	}
	blocked := map[any]bool{}
	var all []trace.Event
	for _, s := range steps {
		if len(s.Params) > 0 {
			task := s.Params[0]
			switch {
			case s.Action == "Block":
				blocked[task] = true
			case s.Action == "Full" && blocked[task] && started[task]:
				end[task] = "HandOver"
			case s.Action == "Full" && blocked[task]:
				end[task] = "GiveUp"
			case end[task] != "":
				all = append(all, trace.Event{Action: end[task], Params: []any{task}})
				delete(end, task)
			}
		}
		all = append(all, s)
	}
	return all
}

func TestGroupConforms(t *testing.T) {
	configs := []struct {
		name         string
		limit, calls int
		all          bool
	}{
		{"GroupOne.cfg", 1, 5, false},
		{"Group.cfg", 2, 4, false},
		{"LargeGroupAll.cfg", 3, 4, true},
	}
	for _, c := range configs {
		for seed := range uint64(runs()) {
			t.Run(fmt.Sprint(c.name, seed), func(t *testing.T) {
				var steps []trace.Event
				synctest.Test(t, func(t *testing.T) {
					steps = trace.Record(func() {
						done := make(chan struct{})
						go func() { // the body can call Goexit
							defer close(done)
							defer func() { _ = recover() }() // Run raises a panic again after Goexit
							randomGroup(t, seed, c.limit, c.calls, c.all)
						}()
						<-done
					})
				})
				check.Conforms(t, "group", addWaits(steps), "-config", c.name, "Group.tla")
			})
		}
	}
}

// runs is the number of random runs for each size. Set TICK_CONFORM_RUNS to change it.
func runs() int {
	if n, err := strconv.Atoi(os.Getenv("TICK_CONFORM_RUNS")); err == nil {
		return n
	}
	return 20
}

func TestMapConforms(t *testing.T) {
	configs := []struct {
		name         string
		limit, items int
	}{
		{"Map.cfg", 3, 4},
		{"MapFewItems.cfg", 4, 2},
		{"LargeMap.cfg", 4, 7},
	}
	for _, c := range configs {
		for seed := range uint64(runs()) {
			t.Run(fmt.Sprint(c.name, seed), func(t *testing.T) {
				var steps []trace.Event
				synctest.Test(t, func(t *testing.T) {
					steps = trace.Record(func() { randomMap(t, seed, c.limit, c.items) })
				})
				// The steps of the group that Map runs on have their own model.
				steps = slices.DeleteFunc(steps, func(e trace.Event) bool {
					switch e.Object.(type) {
					case *group.Group, *core.Gate:
						return true
					}
					return false
				})
				// The start of a worker is two steps that are not recorded.
				check.Conforms(t, "map", steps, "-hidden", "2", "-config", c.name, "Map.tla")
			})
		}
	}
}

func randomMap(t *testing.T, seed uint64, limit, n int) {
	r := rand.New(rand.NewPCG(seed, 1))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sources := make([]*rand.Rand, n)
	for i := range sources {
		sources[i] = rand.New(rand.NewPCG(r.Uint64(), 0))
	}
	canceler := r.IntN(2 * n)
	fails := r.IntN(3) == 0
	_, _ = tick.Map(ctx, tick.Limit(limit), "m", sources, func(_ context.Context, own *rand.Rand) (int, error) {
		if canceler < n && own == sources[canceler] {
			cancelStep(cancel, "Cancel")
		}
		if fails {
			return randomEnd(own)
		}
		for range own.IntN(4) {
			runtime.Gosched()
		}
		return 0, nil
	})
}
