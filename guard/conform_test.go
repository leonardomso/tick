//go:build ticktrace

package guard_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/guard"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/contest"
	"github.com/leonardomso/tick/internal/trace"
)

// conformRuns is the number of runs of each test. Set TICK_CONFORM_RUNS to
// check more schedules.
func conformRuns() int {
	if n, err := strconv.Atoi(os.Getenv("TICK_CONFORM_RUNS")); err == nil {
		return n
	}
	return 40
}

// conforms compares the steps with a model, with constants in place of those
// in its .cfg. hidden is the number of steps that the model may take between two
// recorded ones.
func conforms(t *testing.T, dir, module string, constants map[string]any, hidden int, steps []trace.Event) {
	t.Helper()
	cfg, err := os.ReadFile(filepath.Join("..", "models", dir, module+".cfg"))
	check.Nil(t, err)
	for name, v := range constants {
		line := regexp.MustCompile(`(?m)^  ` + name + ` = .*$`)
		if !line.Match(cfg) {
			t.Fatalf("%s.cfg has no constant %s", module, name)
		}
		cfg = line.ReplaceAll(cfg, []byte(fmt.Sprintf("  %s = %v", name, v)))
	}
	file := filepath.Join(t.TempDir(), "conform.cfg")
	check.Nil(t, os.WriteFile(file, cfg, 0o600))
	check.Conforms(t, dir, steps, "-hidden", strconv.Itoa(hidden), "-config", file, module+".tla")
}

// pause gives other goroutines a chance to run, for a time that is different
// each time.
func pause() {
	switch rand.N(4) {
	case 0:
	case 1:
		runtime.Gosched()
	case 2:
		for range rand.N(2000) { // keep the CPU
		}
	default:
		time.Sleep(rand.N(30 * time.Microsecond))
	}
}

func TestHedgeConforms(t *testing.T) {
	for range conformRuns() {
		const attempts = 4
		delay := (time.Microsecond + rand.N(60*time.Microsecond)) * time.Duration(rand.N(2))
		run := func() {
			var mu sync.Mutex
			reported := []int{}
			hook := &tick.Hook{Panicked: func(_ context.Context, p *tick.PanicError) {
				mu.Lock()
				defer mu.Unlock()
				i, _ := p.Value.(int)
				reported = append(reported, i)
			}}
			ctx, cancel := context.WithCancel(tick.WithHook(context.Background(), hook))
			defer cancel()
			var others sync.WaitGroup
			if rand.N(3) == 0 {
				others.Go(func() {
					time.Sleep(rand.N(2*delay + 1))
					trace.Step(nil, "Cancel", nil)
					cancel()
				})
			}
			outcome := func() string { return []string{"ok", "fail", "fail", "panic", "goexit"}[rand.N(5)] }
			f := func(ctx context.Context) (int, error) {
				i := contest.CopyOf(ctx)
				pause()
				o := outcome()
				if rand.N(2) == 0 {
					select {
					case <-ctx.Done():
					case <-time.After(rand.N(4*delay + 1)):
					}
				}
				trace.Step(nil, "Return", nil, i, o)
				switch o {
				case "ok":
					return i, nil
				case "panic":
					panic(i)
				case "goexit":
					runtime.Goexit()
				}
				return 0, check.ErrBoom
			}
			others.Go(func() {
				state := trace.State{"caller": "end"}
				defer func() { // also after a Goexit
					mu.Lock()
					defer mu.Unlock()
					state["reported"] = reported
					trace.Step(nil, "End", state)
				}()
				v, err := guard.Hedge(delay, attempts, f)(ctx)
				p, panicked := errors.AsType[*tick.PanicError](err)
				state["winners"], state["fatal"] = []int{}, -1
				switch {
				case err == nil:
					state["winners"] = []int{v}
				case panicked:
					state["fatal"] = p.Value
				}
			})
			others.Wait()
		}
		// The function of a copy records its end itself, also if that is a Goexit.
		steps := slices.DeleteFunc(trace.Record(run), func(s trace.Event) bool { return s.Action == "End" && s.Object != nil })
		// Each step also says what only recorded steps change, so that the
		// check has fewer states to follow.
		out, parent := map[int]string{}, false
		for i := range attempts + 1 {
			out[i] = "none"
		}
		for i := range steps {
			switch steps[i].Action {
			case "Return":
				n, _ := steps[i].Params[0].(int)
				out[n], _ = steps[i].Params[1].(string)
			case "Cancel":
				parent = true
			}
			if steps[i].State == nil {
				steps[i].State = trace.State{}
			}
			steps[i].State["out"], steps[i].State["parent"] = maps.Clone(out), parent
		}
		conforms(t, "hedge", "Hedge", map[string]any{"Attempts": attempts}, 8, steps)
	}
}

func TestBreakerConforms(t *testing.T) {
	for range conformRuns() {
		failures, successes, callers, calls := 1+rand.N(3), 1+rand.N(3), 1+rand.N(5), 1+rand.N(6)
		steps := trace.Record(func() {
			b := guard.NewBreaker(guard.BreakerPolicy{
				Failures: failures, Successes: successes, Cooldown: time.Microsecond + rand.N(40*time.Microsecond),
			})
			var wg sync.WaitGroup
			for range callers {
				wg.Go(func() {
					for range calls {
						if rand.N(3) == 0 {
							breakerAnyAllow(b)
						} else {
							breakerAnyCall(b)
						}
						pause()
					}
				})
			}
			wg.Wait()
		})
		// One tick of the model is the whole cooldown. It must have passed
		// before a trial, and never before a refusal.
		var withTicks []trace.Event
		cooling, epoch := false, any(uint64(0))
		for _, s := range steps {
			if cooling && s.Action == "Trial" {
				withTicks = append(withTicks, trace.Event{Action: "Tick"})
			}
			if s.State["epoch"] != epoch {
				cooling = s.State["state"] == "open" || s.Action == "Trial" && s.Params[0] == true
			}
			epoch = s.State["epoch"]
			withTicks = append(withTicks, s)
		}
		conforms(t, "breaker", "Breaker", map[string]any{
			"Failures": failures, "Successes": successes, "Loose": "TRUE", "Cooldown": 1, "Calls": callers * calls, "Refusals": callers * calls,
		}, 0, withTicks)
	}
}

// breakerAnyAllow asks for a call, and often says how it ended, sometimes twice or late.
func breakerAnyAllow(b *guard.Breaker) {
	call, err := b.Allow(context.Background())
	if err != nil {
		return
	}
	pause()
	for range rand.N(3) {
		pause()
		call.Record([]error{nil, check.ErrBoom, tick.ErrNotStarted}[rand.N(3)])
	}
}

// breakerAnyCall makes a call that ends in a random way.
func breakerAnyCall(b *guard.Breaker) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = recover() }()
		_, _ = b.Wrap(func(context.Context) (int, error) {
			pause()
			switch rand.N(8) {
			case 0:
				cancel()
				return 0, context.Canceled
			case 1:
				return 0, tick.ErrNotStarted
			case 2:
				panic("p")
			case 3:
				runtime.Goexit()
			case 4, 5:
				return 0, check.ErrBoom
			}
			return 1, nil
		})(ctx)
	}()
	<-done
}

func TestRateLimiterConforms(t *testing.T) {
	for i := range conformRuns() {
		const callers = 7
		count, per, burst := 1+rand.N(4), 1+rand.N(7), 1+rand.N(3)
		var steps []trace.Event
		// The fake clock moves in whole nanoseconds, like the clock of the model.
		check.Bubble(t, strconv.Itoa(i), func(*testing.T) {
			steps = trace.Record(func() {
				r := guard.NewRateLimiterForTest(guard.RatePolicy{Count: count, Per: time.Duration(per), Burst: burst})
				var wg sync.WaitGroup
				for range callers {
					ctx, cancel := context.WithCancel(context.Background())
					if rand.N(3) == 0 {
						ctx, cancel = context.WithTimeout(context.Background(), 4)
					}
					wg.Go(func() { defer cancel(); _ = r.Wait(ctx) })
					if rand.N(3) == 0 {
						wg.Go(func() { time.Sleep(time.Duration(rand.N(12))); cancel() })
					}
					switch rand.N(3) {
					case 0:
						time.Sleep(time.Duration(rand.N(4)))
					case 1:
						synctest.Wait()
					}
				}
				wg.Wait()
			})
		})
		var withTicks []trace.Event
		now := int64(0)
		for _, s := range steps {
			name, _ := s.Params[0].(string) // "c3" is the third caller
			n, err := strconv.Atoi(name[1:])
			check.Nil(t, err)
			s.Params[0] = n
			for at, ok := s.State["now"].(int64); ok && now < at; {
				now++
				withTicks = append(withTicks, trace.Event{Action: "Tick", State: trace.State{"now": now}})
			}
			s.State["now"] = now
			withTicks = append(withTicks, s)
		}
		conforms(t, "ratelimit", "RateLimiter", map[string]any{
			"Callers": callers, "Count": count, "Per": per, "Burst": burst, "Deadlines": "{0, 4}", "LastTick": 900,
		}, 3, withTicks)
	}
}
