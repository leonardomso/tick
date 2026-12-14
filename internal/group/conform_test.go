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
	"sync"
	"sync/atomic"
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

// withoutLost removes the steps of lost errors, which have their own model. The garbage
// collector makes them, also for the tasks of an earlier test.
func withoutLost(steps []trace.Event) []trace.Event {
	return slices.DeleteFunc(steps, func(e trace.Event) bool { return core.IsLost(e.Object) })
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
	_, _ = run(ctx, tick.Limit(limit), func(_ context.Context, g *tick.Group) (int, error) {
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
				check.Conforms(t, "group", withoutLost(steps), "-config", c.name, "Group.tla")
			})
		}
	}
}

// randomScope starts calls tasks from two goroutines, also after Close, and from other
// tasks. It calls Close and Drain once each, in any order. The context of the Drain can end
// at any time.
func randomScope(t *testing.T, seed uint64, limit, calls int) {
	r := rand.New(rand.NewPCG(seed, 2))
	quiet := &tick.Hook{
		Lost:     func(context.Context, tick.TaskInfo, error) {},
		Panicked: func(context.Context, *tick.PanicError) {},
	}
	s := tick.Open(tick.WithHook(t.Context(), quiet), tick.Limit(limit))
	var left atomic.Int64
	left.Store(int64(calls))
	pause := func(n int) {
		for range n {
			runtime.Gosched()
		}
	}
	var wg sync.WaitGroup
	for range 2 {
		own := rand.New(rand.NewPCG(r.Uint64(), 0))
		wg.Go(func() {
			for left.Add(-1) >= 0 {
				pause(own.IntN(12))
				inner, end := own.IntN(4) == 0, rand.New(rand.NewPCG(own.Uint64(), 0))
				s.Go("outer", func(context.Context) (int, error) {
					if inner && left.Add(-1) >= 0 {
						s.Go("inner", check.Value(1))
					}
					return randomEnd(end)
				})
			}
		})
	}
	closes, cancels, drains, gives := r.IntN(30), r.IntN(60), r.IntN(30), r.IntN(20)
	drainCtx, giveUp := context.WithCancel(context.Background())
	defer giveUp()
	wg.Go(func() {
		pause(drains)
		if gives < 10 {
			go func() {
				pause(gives)
				giveUp()
			}()
		}
		_ = s.Drain(drainCtx)
	})
	wg.Go(func() {
		pause(closes)
		_ = s.Close(context.Background())
	})
	if cancels < 30 {
		wg.Go(func() {
			pause(cancels)
			cancelStep(s.Cancel, "Cancel")
		})
	} else {
		// The clock moves only when all is blocked: a full scope that waits for itself.
		time.AfterFunc(time.Second, func() { cancelStep(s.Cancel, "Cancel") })
	}
	wg.Wait()
}

func TestScopeConforms(t *testing.T) {
	configs := []struct {
		name         string
		limit, calls int
	}{
		{"GroupScopeOne.cfg", 1, 3},
		{"GroupScope.cfg", 2, 3},
		{"LargeGroupScope.cfg", 2, 4},
	}
	for _, c := range configs {
		for seed := range uint64(2 * runs()) {
			t.Run(fmt.Sprint(c.name, seed), func(t *testing.T) {
				var steps []trace.Event
				synctest.Test(t, func(t *testing.T) {
					steps = trace.Record(func() { randomScope(t, seed, c.limit, c.calls) })
				})
				check.Conforms(t, "group", withoutLost(steps), "-config", c.name, "Group.tla")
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
				steps = slices.DeleteFunc(withoutLost(steps), func(e trace.Event) bool {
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
	f := func(_ context.Context, own *rand.Rand) (int, error) {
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
	}
	switch seed % 3 { // each has its own loop
	case 0:
		_, _ = tick.Map(ctx, tick.Limit(limit), "m", sources, f)
	case 1:
		_ = tick.ForEach(ctx, tick.Limit(limit), "m", sources, func(ctx context.Context, own *rand.Rand) error {
			_, err := f(ctx, own)
			return err
		})
	case 2:
		_ = tick.ForEachIndex(ctx, tick.Limit(limit), "m", n, func(ctx context.Context, i int) error {
			_, err := f(ctx, sources[i])
			return err
		})
	}
}
