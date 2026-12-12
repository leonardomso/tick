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
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/trace"
	"github.com/leonardomso/tick/pool"
)

// TestPoolConforms compares random runs of a pool with models/pool.
func TestPoolConforms(t *testing.T) {
	for i := range 60 {
		seed := rand.Uint64()
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			r := rand.New(rand.NewPCG(seed, 0))
			workers, queue, tasks, shutdowns := 1+r.IntN(3), r.IntN(3), 2+r.IntN(4), 1+r.IntN(2)
			kinds := make([]int, 4)
			run := func() { randomRun(r, workers, queue, tasks, shutdowns, kinds) }
			steps := trace.Record(func() {
				if i%2 == 0 {
					run() // the scheduler of Go chooses the order
				} else {
					synctest.Test(t, func(*testing.T) { run() }) // the fake clock does
				}
			})
			for i := range steps {
				state := trace.State{"n": i + 1}
				maps.Copy(state, steps[i].State)
				steps[i].State = state
			}
			check.Conforms(t, "pool", steps, "-hidden", "2", "-config", writeConfig(t, workers, queue, shutdowns, kinds), "PoolTrace.tla")
		})
	}
}

// pause waits a short time, or not at all.
func pause(n int) {
	switch {
	case n < 3:
	case n < 6:
		runtime.Gosched()
	default:
		time.Sleep(time.Duration(n-5) * 10 * time.Microsecond)
	}
}

// randomRun counts the tasks of each kind: those of TryGo first, and of each
// the ones with a context that ends first.
func randomRun(r *rand.Rand, workers, queue, tasks, shutdowns int, kinds []int) {
	p := pool.New("p", pool.Workers(workers), pool.Queue(queue))
	var wg sync.WaitGroup
	// endLater returns a context that the model calls name, and ends it later.
	endLater := func(action, name string, patience int) context.Context {
		ctx, cancel := context.WithCancel(context.Background())
		wg.Go(func() {
			pause(patience)
			done := trace.Order()
			cancel()
			trace.Step(p, action, nil, trace.Name(name, ctx))
			done()
		})
		return ctx
	}
	for range tasks {
		start, length, how, kind, patience := r.IntN(10), r.IntN(12), r.IntN(4), r.IntN(4), r.IntN(20)
		kinds[kind]++
		f := func(ctx context.Context) (int, error) {
			pause(length)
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
			pause(start)
			ctx := context.Background()
			if kind%2 == 0 {
				ctx = endLater("EndContext", []string{"tryCtx", "", "goCtx"}[kind], patience)
			}
			if kind < 2 {
				_, _ = p.TryGo(ctx, f)
			} else {
				_, _ = p.Go(ctx, f).Wait()
			}
		})
	}
	for i := range shutdowns {
		start, patience := r.IntN(20), r.IntN(25)
		wg.Go(func() {
			pause(start)
			type number struct{}
			ctx := context.WithValue(context.Background(), number{}, i) // each call needs its own, for its name
			if patience < 15 {
				ctx = endLater("TimeOut", "s", patience)
			}
			_ = p.Shutdown(ctx)
		})
	}
	wg.Wait()
}

// writeConfig returns the configuration of the model for one run. The names of
// the tasks come from Pool.send.
func writeConfig(t *testing.T, workers, queue, shutdowns int, kinds []int) string {
	names := func(prefix string, n int) string {
		all := make([]string, n)
		for i := range all {
			all[i] = fmt.Sprint(prefix, i+1)
		}
		return strings.Join(all, ", ")
	}
	set := func(sets ...string) string { // without the empty ones
		return strings.Join(slices.DeleteFunc(sets, func(s string) bool { return s == "" }), ", ")
	}
	tryCtx, try, goCtx, wait := names("tryCtx", kinds[0]), names("try", kinds[1]), names("goCtx", kinds[2]), names("go", kinds[3])
	config := fmt.Sprintf(`SPECIFICATION Spec
CONSTANTS
  Tasks = {%s}
  Try = {%s}
  Cancelable = {%s}
  Stuck = {}
  Workers = %d
  Queue = %d
  Shutdowns = {%s}
  Mistake = "none"
INVARIANT Promises
`, set(tryCtx, try, goCtx, wait), set(tryCtx, try), set(tryCtx, goCtx), workers, queue, names("s", shutdowns))
	file := filepath.Join(t.TempDir(), "Run.cfg")
	check.Nil(t, os.WriteFile(file, []byte(config), 0o600))
	return file
}
