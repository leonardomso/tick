package race_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

// racer is a task of a race program.
type racer struct {
	runs  time.Duration
	ends  string
	obeys bool          // it ends early if it is canceled
	slow  time.Duration // how long it takes to obey
}

type raceProgram struct {
	limit  int
	tasks  []racer
	parent time.Duration // the end of the context of the caller, or 0
}

const raceUnit = 1 << 20 // nanoseconds; the bits below keep two events apart

func readRaceProgram(data []byte) raceProgram {
	next := func(n int) int {
		if len(data) == 0 {
			return 0
		}
		b := data[0]
		data = data[1:]
		return int(b) % n
	}
	p := raceProgram{limit: 1 + next(9), tasks: make([]racer, 1+next(8))}
	if d := next(16); d > 0 {
		p.parent = time.Duration(d*raceUnit + 1<<16)
	}
	for i := range p.tasks {
		p.tasks[i] = racer{
			runs:  time.Duration((1+next(8))*raceUnit + 1<<i),
			ends:  []string{"error", "panic", "goexit", "success", "error"}[next(5)],
			obeys: next(3) > 0,
			slow:  time.Duration((1+next(4))*raceUnit + 1<<(8+i)),
		}
	}
	return p
}

// raceResult is all that the caller of Race can see.
type raceResult struct {
	kind                 string // "success", "panic" or "error"
	by                   int    // the task that decided, or -1
	canceled, notStarted bool
	failed               string // the tasks whose own error is in the result, in order
	reports              string // the tasks whose panic was reported
	started              int32
	at                   time.Duration
}

// raceReference finds the result of p without goroutines.
func raceReference(p raceProgram) raceResult {
	const never = time.Duration(1 << 62)
	want := raceResult{kind: "error", by: -1}
	parent := p.parent
	if parent == 0 {
		parent = never
	}
	over := parent // the end of the context of the tasks
	ends := map[int]time.Duration{}
	var now time.Duration
	var reports []int
	var failed []int
	for next := 0; ; {
		for next < len(p.tasks) && len(ends) < p.limit && now < over {
			ends[next] = now + p.tasks[next].runs
			next++
			want.started++
		}
		// What ends first? A cancel moves the end of a task that obeys.
		first, at := -1, never
		for i, end := range ends {
			if t := p.tasks[i]; t.obeys && over < end {
				end = over + t.slow
			}
			if end < at {
				first, at = i, end
			}
		}
		if first < 0 {
			want.canceled = want.canceled || next < len(p.tasks)
			break
		}
		now = at
		how := p.tasks[first].ends
		if p.tasks[first].obeys && over < ends[first] {
			how = "canceled"
		}
		delete(ends, first)
		switch {
		case want.by >= 0:
			if how == "panic" {
				reports = append(reports, first)
			}
		case how == "success" || how == "panic":
			want.kind, want.by, over = how, first, min(over, now)
		default:
			if how == "error" {
				failed = append(failed, first)
			}
			want.canceled = want.canceled || parent < now
		}
	}
	want.at = now
	if want.by >= 0 {
		want.canceled, failed = false, nil
	}
	slices.Sort(failed)
	want.failed = fmt.Sprint(failed)
	slices.Sort(reports)
	want.reports = fmt.Sprint(reports)
	return want
}

func runRaceProgram(t *testing.T, p raceProgram) raceResult {
	t.Helper()
	var r check.Reports
	ctx := tick.WithHook(context.Background(), r.Hook())
	start := time.Now()
	if p.parent > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, start.Add(p.parent))
		defer cancel()
	}
	var started, running atomic.Int32
	tasks := make([]func(context.Context) (int, error), len(p.tasks))
	failures := make([]error, len(p.tasks))
	for i, task := range p.tasks {
		failures[i] = fmt.Errorf("failure %d", i)
		tasks[i] = func(ctx context.Context) (int, error) {
			started.Add(1)
			if n := running.Add(1); int(n) > p.limit {
				t.Errorf("%d tasks run at once, the limit is %d", n, p.limit)
			}
			defer running.Add(-1)
			timer := time.NewTimer(task.runs)
			defer timer.Stop()
			done := ctx.Done()
			if !task.obeys {
				done = nil
			}
			select {
			case <-timer.C:
			case <-done:
				time.Sleep(task.slow)
				return 0, ctx.Err()
			}
			switch task.ends {
			case "success":
				return i, nil
			case "panic":
				panic(i)
			case "goexit":
				runtime.Goexit()
			}
			return 0, failures[i]
		}
	}
	val, err := tick.Race(ctx, tick.Limit(p.limit), "r", tasks...)
	got := raceResult{kind: "error", by: -1, started: started.Load(), at: time.Since(start)}
	if n := running.Load(); n != 0 {
		t.Errorf("%d tasks still run after Race", n)
	}
	reports := make([]int, 0, r.Count())
	for _, panicked := range r.Panics() {
		i, _ := panicked.Value.(int)
		reports = append(reports, i)
	}
	slices.Sort(reports)
	got.reports, got.failed = fmt.Sprint(reports), "[]"
	if err == nil {
		got.kind, got.by = "success", val
		return got
	}
	if panicked, ok := errors.AsType[*tick.PanicError](err); ok {
		got.kind = "panic"
		got.by, _ = panicked.Value.(int)
		return got
	}
	var failed []int
	last := -1
	for i, failure := range failures {
		if errors.Is(err, failure) {
			failed = append(failed, i)
			at := strings.Index(err.Error(), failure.Error())
			if at < last {
				t.Errorf("the failures are not in order: %v", err)
			}
			last = at
		}
	}
	got.failed = fmt.Sprint(failed)
	got.canceled = errors.Is(err, context.DeadlineExceeded)
	got.notStarted = errors.Is(err, tick.ErrNotStarted)
	return got
}

func FuzzRace(f *testing.F) {
	f.Add([]byte{})
	// A slow success, a panic that comes after it, and tasks that never start.
	f.Add([]byte{1, 4, 0, 3, 3, 1, 0, 5, 1, 0, 0, 1, 0, 1, 1, 2, 3, 0, 0})
	// All tasks fail, and then the context ends.
	f.Add([]byte{2, 2, 15, 1, 0, 0, 0, 1, 2, 0, 0, 2, 0, 0, 0})
	// The context ends while a task ignores it and others wait for a slot.
	f.Add([]byte{0, 3, 2, 6, 0, 0, 0, 1, 1, 1, 1, 1, 1, 1, 1})
	f.Fuzz(func(t *testing.T, data []byte) {
		synctest.Test(t, func(t *testing.T) {
			p := readRaceProgram(data)
			got, want := runRaceProgram(t, p), raceReference(p)
			if got != want {
				t.Errorf("%+v:\ngot  %+v\nwant %+v", p, got, want)
			}
		})
	})
}
