//go:build ticktrace

package stream_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/trace"
)

// user is the object of the steps that the test itself records. They need no
// trace point in stream, so they also describe a later scheduler.
const user = "user"

func act(action string, params ...any) { trace.Step(user, action, nil, params...) }

// randomRun ranges once over a stream with random calls, reader and cancel. It
// records each step that a user can see.
func randomRun(seed uint64) {
	const maxItems = 6
	rng := rand.New(rand.NewPCG(seed, 2))
	limit, n := min(1+rng.IntN(4), 1+rng.IntN(4)), max(rng.IntN(maxItems+1), rng.IntN(maxItems+1))
	var plan [maxItems]string // what each call does
	for i := range plan {
		plan[i] = []string{"ok", "ok", "ok", "fail", "panic", "exit", "cut", "cut"}[rng.IntN(8)]
	}
	quiet := rng.IntN(3) == 0 // no call goes wrong, so that the reader and the cancel decide the run
	if quiet {
		plan = [maxItems]string{"ok", "ok", "ok", "ok", "ok", "ok"}
	}
	if rng.IntN(4) == 0 { // a panic cuts the call before it
		plan = [maxItems]string{"ok", "ok", "ok", "ok", "ok", "ok"}
		at := rng.IntN(maxItems - 1)
		plan[at], plan[at+1] = "cut", "panic"
	}
	itemsEnd := []string{"ended", "ended", "ended", "panicked", "exited"}[rng.IntN(5)]
	leaveAt := rng.IntN(maxItems + 3)
	var waits [4 * maxItems]int // each place in the run has its own random wait
	for i := range waits {
		waits[i] = rng.IntN(60)
	}
	wait := func(place, i int) {
		switch w := waits[place*maxItems+i%maxItems]; {
		case w > 30:
			time.Sleep(time.Duration(w) * time.Microsecond)
		case w > 10:
			runtime.Gosched()
		}
	}

	var reports check.Reports
	ctx, cancel := context.WithCancel(tick.WithHook(context.Background(), reports.Hook()))
	defer cancel()
	var canceler sync.WaitGroup
	defer canceler.Wait()
	trace.Step(user, "", trace.State{"limit": limit})
	if rng.IntN(2) == 0 {
		after := time.Duration(rng.IntN(300)) * time.Microsecond
		canceler.Go(func() {
			time.Sleep(after)
			act("Cancel")
			cancel()
		})
	}

	items := func(yield func(int) bool) {
		defer func() { // also after a yield that returned false
			act("ItemsEnd", itemsEnd)
			switch itemsEnd {
			case "panicked":
				panic("items")
			case "exited":
				runtime.Goexit()
			}
		}()
		act("Ask")
		for i := range n {
			wait(0, i)
			act("Give")
			if !yield(i) {
				act("Stop")
				return
			}
			act("Ask")
		}
	}
	f := func(ctx context.Context, i int) (int, error) {
		act("Begin", i)
		wait(1, i)
		switch plan[i] {
		case "fail":
			act("End", i, "fail")
			return 0, check.ErrBoom
		case "panic":
			act("End", i, "panic")
			panic(i)
		case "exit":
			act("End", i, "fail")
			runtime.Goexit()
		case "cut":
			select {
			case <-ctx.Done():
				act("End", i, "cut")
				return 0, ctx.Err()
			case <-time.After(500 * time.Microsecond):
			}
		}
		act("End", i, "ok")
		return i, nil
	}

	read := 0
	shown := []any{"none", 0}
	for _, err := range tick.Stream(ctx, tick.Limit(limit), "s", items, f) {
		if err != nil {
			shown = shownError(err, read)
		} else {
			read++
		}
		trace.Step(user, "Body", trace.State{"read": read, "shown": shown})
		wait(2, read)
		if err != nil || read-1 == leaveAt {
			act("Leave")
			if err == nil {
				break
			}
			continue // the stream ends by itself
		}
		act("More")
	}
	panics := reports.Panics()
	reported := make([]int, 0, len(panics))
	for _, p := range panics {
		reported = append(reported, panicIndex(p))
	}
	trace.Step(user, "Return", trace.State{"reported": reported})
}

// shownError is the value of shown in the model for err.
func shownError(err error, read int) []any {
	if p, ok := errors.AsType[*tick.PanicError](err); ok {
		return []any{"panic", panicIndex(p)}
	}
	if errors.Is(err, context.Canceled) {
		return []any{"cancel", read}
	}
	return []any{"fail", read}
}

func panicIndex(p *tick.PanicError) int {
	i, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(p.Task, "s["), "]"))
	if err != nil {
		panic(err)
	}
	return i
}

// TestStreamConforms compares real runs with both models: the scheduler, and
// what users see.
func TestStreamConforms(t *testing.T) {
	for seed := range uint64(100) {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			steps := trace.Record(func() { randomRun(seed) })
			seen := slices.DeleteFunc(slices.Clone(steps), func(e trace.Event) bool { return e.Object != user })
			conforms(t, "TraceView", seen)

			// In this model, Ask and Stop are the steps of the producer.
			all := slices.DeleteFunc(steps, func(e trace.Event) bool {
				if e.Object == user {
					return e.Action == "Ask" || e.Action == "Stop"
				}
				kind := fmt.Sprintf("%T", e.Object)
				return !strings.HasPrefix(kind, "*stream.") && !strings.HasPrefix(kind, "*item.") // of a group or a gate
			})
			conforms(t, "TraceStream", all)
		})
	}
}

// conforms compares steps with a model that follows the module Log. It writes
// that module next to a copy of the models.
func conforms(t *testing.T, model string, steps []trace.Event) {
	t.Helper()
	const models = "../../models/stream"
	dir := t.TempDir()
	check.Nil(t, os.CopyFS(dir, os.DirFS(models)))
	var log strings.Builder
	log.WriteString("---- MODULE Log ----\nLog == <<")
	for i, e := range steps[1:] { // the first one is the initial state
		if i > 0 {
			log.WriteString(", ")
		}
		fmt.Fprintf(&log, "<<%q", e.Action)
		for _, p := range e.Params {
			fmt.Fprintf(&log, ", %#v", p)
		}
		log.WriteString(">>")
	}
	log.WriteString(">>\n====\n")
	check.Nil(t, os.WriteFile(filepath.Join(dir, "Log.tla"), []byte(log.String()), 0o600))
	for i := range steps {
		steps[i].Params = nil // they are in Log
	}
	file := filepath.Join(dir, model)
	check.Conforms(t, "stream", steps, "-hidden", "24", "-config", file+".conform", file+".tla")
}
