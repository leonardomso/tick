//go:build ticktrace

package batch_test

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

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/batch"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/trace"
)

// TestBatcherConforms compares random runs of a batcher with models/batch.
func TestBatcherConforms(t *testing.T) {
	for i := range 60 {
		seed := rand.Uint64()
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			r := rand.New(rand.NewPCG(seed, 0))
			s := setup{size: 1 + r.IntN(3), wait: r.IntN(3), limit: 1 + r.IntN(2), callers: 2 + r.IntN(6), shutdowns: 1 + r.IntN(2), stay: r.IntN(2) == 0}
			steps := trace.Record(func() {
				if i%2 == 0 {
					s.run(r) // the scheduler of Go chooses the order
				} else {
					synctest.Test(t, func(*testing.T) { s.run(r) }) // the fake clock does
				}
			})
			// In the model, Close goes on to Await at once.
			steps = slices.DeleteFunc(steps, func(e trace.Event) bool { return e.Action == "Await" })
			for i := range steps {
				state := trace.State{"n": i + 1}
				maps.Copy(state, steps[i].State)
				steps[i].State = state
			}
			check.Conforms(t, "batch", steps, "-hidden", "2", "-config", s.config(t), "BatchTrace.tla")
		})
	}
}

type setup struct {
	size, wait, limit, callers, shutdowns int
	stay                                  bool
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

func (s setup) run(r *rand.Rand) {
	type choice struct{ length, how int }
	choices := make([]choice, s.callers)
	for i := range choices {
		choices[i] = choice{r.IntN(12), r.IntN(6)}
	}
	// The first item of a batch chooses what the function does.
	b := batch.New("b", func(ctx context.Context, items []int) ([]int, error) {
		c := choices[items[0]]
		pause(c.length)
		switch c.how {
		case 0:
			runtime.Goexit()
		case 1:
			return nil, check.ErrBoom
		case 2:
			return items, context.Cause(ctx)
		}
		return items, nil
	}, batch.Policy{MaxSize: s.size, MaxWait: time.Duration(s.wait) * 20 * time.Microsecond, Limit: tick.Limit(s.limit), WaitForAnswer: s.stay})

	var wg sync.WaitGroup
	for i := range s.callers {
		start, patience := r.IntN(15), r.IntN(40)
		wg.Go(func() {
			pause(start)
			ctx := context.Background()
			if patience < 20 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				defer cancel()
				wg.Go(func() { pause(patience); cancel() })
			}
			_, _ = b.Do(ctx, i)
		})
	}
	for i := range s.shutdowns {
		start, patience := r.IntN(25), r.IntN(25)
		wg.Go(func() {
			pause(start)
			type number struct{}
			ctx := context.WithValue(context.Background(), number{}, i) // each call needs its own, for its name
			if patience < 15 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				wg.Go(func() {
					pause(patience)
					done := trace.Order()
					cancel()
					trace.Step(b, "TimeOut", nil, trace.Name("s", ctx))
					done()
				})
			}
			_ = b.Shutdown(ctx)
		})
	}
	wg.Wait()
}

// config returns the configuration of the model for one run. The names of the
// callers come from caller in batch.go.
func (s setup) config(t *testing.T) string {
	names := func(prefix string, n int) string {
		all := make([]string, n)
		for i := range all {
			all[i] = fmt.Sprint(prefix, i+1)
		}
		return strings.Join(all, ", ")
	}
	config := fmt.Sprintf(`SPECIFICATION Spec
CONSTANTS
  Callers = {%s}
  Impatient = {%[1]s}
  Size = %d
  Wait = %s
  Limit = %d
  Shutdowns = {%s}
  Stay = %s
  Mistake = "none"
INVARIANT Promises
`, names("c", s.callers), s.size, strings.ToUpper(strconv.FormatBool(s.wait > 0)), s.limit, names("s", s.shutdowns), strings.ToUpper(strconv.FormatBool(s.stay)))
	file := filepath.Join(t.TempDir(), "Run.cfg")
	check.Nil(t, os.WriteFile(file, []byte(config), 0o600))
	return file
}
