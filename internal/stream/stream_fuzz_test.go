package stream_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math/rand/v2"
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

// How a function of the script ends.
const (
	endOK = iota
	endFail
	endPanic
	endGoexit
	endAgain // only items: it yields again after yield returned false
	endCut   // only a call: it returned the error of its context
)

const (
	scriptItems = 8
	never       = time.Duration(1<<63 - 1)
)

// script is one range over a stream, and all that its functions do.
type script struct {
	limit tick.Limit
	items []scriptItem

	lastGive time.Duration // what items does after its last item
	end      int           // how items ends then
	stopped  int           // how items ends if yield returns false

	leaveAt  int // the number of results after which the reader leaves, or 0
	leaveBy  int // endOK (break), endPanic or endGoexit
	cancelAt time.Duration
	exact    bool // no two events have the same time
	byEnd    bool // the stream is a StreamUnordered
}

type scriptItem struct {
	give, call, read time.Duration // how long items, f and the loop body take
	end              int           // how f ends
	polite           bool          // f stops when its context ends
}

// newScript makes a script of any data. A short one ends with zeros.
func newScript(data []byte) script {
	next := func(n int) int {
		if len(data) == 0 {
			return 0
		}
		b := data[0]
		data = data[1:]
		return int(b) % n
	}
	s := script{exact: next(4) != 0}
	// In an exact script, each wait has a bit of its own. The time of an event
	// is a sum of waits, so two events never have the same time.
	bit := time.Duration(1)
	wait := func(n int) time.Duration {
		d := time.Duration(next(n)) * time.Second
		if s.exact {
			d += bit
			bit *= 2
		}
		return d
	}
	s.limit = tick.Limit(1 + next(scriptItems+2))
	s.items = make([]scriptItem, next(scriptItems+1))
	for i := range s.items {
		it := &s.items[i]
		it.give, it.call, it.read = wait(4), wait(6), wait(4)
		it.polite = next(2) == 1
		it.end = []int{endOK, endOK, endOK, endOK, endOK, endOK, endFail, endPanic, endGoexit}[next(9)]
	}
	s.lastGive = wait(4)
	s.end = []int{endOK, endOK, endOK, endPanic, endGoexit}[next(5)]
	s.stopped = []int{endOK, endOK, endOK, endPanic, endGoexit, endAgain}[next(6)]
	s.leaveAt = next(2 * scriptItems)
	s.leaveBy = []int{endOK, endPanic, endGoexit}[next(3)]
	s.cancelAt = never
	if c := next(40); c > 0 {
		s.cancelAt = time.Duration(c-1) * time.Second / 2
		if s.exact && c > 1 {
			s.cancelAt += bit
		}
	}
	return s
}

// outcome is what one can see of a range.
type outcome struct {
	results  []time.Duration // when the reader got each one
	order    []int           // the item of each one
	failure  string          // the error that it got, as a kind and an index
	failedAt time.Duration
	given    int   // the items that items gave
	calls    []int // how each call ended, for those that began
	reported []int // the panics that the hook got, sorted
	returned time.Duration
}

// expect is the reference: the same range without any concurrency. It moves a
// clock from event to event.
func (s script) expect() outcome { //nolint:gocritic // it is one list of events
	const (
		room = iota // items waits for room
		work        // items runs
		over        // items has returned
	)
	var out outcome
	var now time.Duration
	var ends []time.Duration // of each call
	source, sourceWake := room, time.Duration(0)
	reading, readerWake, leaving, left := false, time.Duration(0), false, false
	known, parentEnded := false, false // a failure, and the end of ctx
	cause, sourceError := "", ""
	panics := map[int]bool{}
	var order []int // the calls that have ended, the first one first
	stopAt := -1    // the number of them when items failed, for a StreamUnordered

	cut := func(why string) {
		if cause != "" {
			return
		}
		cause = why
		for i, end := range ends {
			if end > now && s.items[i].polite {
				ends[i], out.calls[i] = now, endCut
			}
		}
	}
	endSource := func(how int) {
		source = over
		switch how {
		case endPanic, endAgain:
			known, sourceError = true, fmt.Sprint("panic ", len(ends))
			panics[len(ends)] = true
			cut(sourceError)
		case endGoexit:
			known, sourceError = true, fmt.Sprint("goexit ", len(ends))
			if s.byEnd {
				cut("failure")
			}
		}
		if s.byEnd && sourceError != "" {
			stopAt = len(order)
		}
	}
	noted := make([]bool, len(s.items))
	show := func(failure string) {
		out.failure, out.failedAt, left = failure, now, true
		cut("left")
	}
	// nextResult is the item of result at, and says if it is ready.
	nextResult := func(at int) (int, bool) {
		if !s.byEnd {
			return at, at < len(ends) && ends[at] <= now
		}
		if at < len(order) {
			return order[at], true
		}
		return -1, false
	}
	// step does one thing that happens now. It reports false if nothing is left.
	step := func() bool {
		if now >= s.cancelAt && !parentEnded {
			parentEnded = true
			cut("cancel")
			return true
		}
		for i, end := range ends {
			if end > now || noted[i] {
				continue
			}
			noted[i] = true
			order = append(order, i)
			switch out.calls[i] {
			case endPanic:
				known, panics[i] = true, true
				cut(fmt.Sprint("panic ", i))
			case endFail, endGoexit:
				known = true
				if s.byEnd {
					cut("failure")
				}
			}
			return true
		}
		if reading && readerWake <= now {
			reading = false
			if leaving {
				left = true
				cut("left")
			}
			return true
		}
		if at := len(out.results); !reading && !left {
			i, ready := nextResult(at)
			switch {
			case at == stopAt:
				show(sourceError)
				return true
			case ready:
				switch out.calls[i] {
				case endOK:
					out.results, out.order = append(out.results, now), append(out.order, i)
					reading, readerWake = true, now+s.items[at].read
					leaving = at+1 == s.leaveAt
				case endFail:
					show(fmt.Sprint("fail ", i))
				case endPanic:
					show(fmt.Sprint("panic ", i))
				case endGoexit:
					show(fmt.Sprint("goexit ", i))
				case endCut:
					if cause == "cancel" {
						show(fmt.Sprint("cancel ", at))
					} else {
						show(cause) // the panic that cut it
					}
				}
				return true
			case at == len(ends) && source == over:
				if sourceError != "" {
					show(sourceError)
				} else {
					left = true
					cut("left")
				}
				return true
			}
		}
		switch {
		case source == work && sourceWake <= now && out.given == len(s.items):
			endSource(s.end)
			return true
		case source == work && sourceWake <= now:
			it := s.items[out.given]
			out.given++
			switch {
			case cause != "":
				if parentEnded {
					sourceError = fmt.Sprint("not started ", len(ends))
				}
				endSource(s.stopped)
			case known:
				endSource(s.stopped)
			default:
				ends = append(ends, now+it.call)
				out.calls = append(out.calls, it.end)
				source = room
			}
			return true
		case source == room && (cause != "" || len(ends)-len(out.results) < int(s.limit)):
			if known || (cause != "" && !parentEnded) {
				endSource(s.stopped)
				return true
			}
			source, sourceWake = work, now+s.lastGive
			if out.given < len(s.items) {
				sourceWake = now + s.items[out.given].give
			}
			return true
		}
		return false
	}
	for {
		for step() {
		}
		next := never
		for _, end := range ends {
			if end > now {
				next = min(next, end)
			}
		}
		if source == work {
			next = min(next, sourceWake)
		}
		if reading {
			next = min(next, readerWake)
		}
		if next == never { // only a cancel could still come, and nothing waits for it
			break
		}
		if !parentEnded {
			next = min(next, s.cancelAt)
		}
		now = next
	}
	for i := range scriptItems + 1 {
		if panics[i] && out.failure != fmt.Sprint("panic ", i) {
			out.reported = append(out.reported, i)
		}
	}
	out.returned = now
	return out
}

var errScriptStop = errors.New("the script ends ctx")

// run does the script with a real stream. It must be called in a bubble.
func (s script) run(t *testing.T) (outcome, []bool) { //nolint:gocritic // it is a copy on purpose
	t.Helper()
	start := time.Now()
	var out outcome
	var reports check.Reports
	var running, starts, ends atomic.Int64
	hook := reports.Hook()
	hook.TaskStart = func(ctx context.Context, _ tick.TaskInfo) context.Context { starts.Add(1); return ctx }
	hook.TaskEnd = func(context.Context, tick.TaskInfo, error) { ends.Add(1) }
	ctx, cancel := context.WithCancelCause(tick.WithHook(t.Context(), hook))
	defer cancel(nil)
	if s.cancelAt == 0 {
		cancel(errScriptStop)
	} else if s.cancelAt != never {
		defer time.AfterFunc(s.cancelAt, func() { cancel(errScriptStop) }).Stop()
	}

	var inItems, inBody atomic.Bool
	items := func(yield func(int) bool) {
		inItems.Store(true)
		defer inItems.Store(false)
		for i := range s.items {
			time.Sleep(s.items[i].give)
			out.given++
			if yield(i) {
				continue
			}
			if s.stopped == endAgain {
				yield(i)
			}
			finish(s.stopped)
			return
		}
		time.Sleep(s.lastGive)
		finish(s.end)
	}
	calls := make([]int, len(s.items))
	began := make([]bool, len(s.items))
	f := func(ctx context.Context, i int) (int, error) {
		began[i] = true
		if n := running.Add(1); n > int64(s.limit) {
			t.Errorf("%d calls run at once, but the limit is %d", n, s.limit)
		}
		defer running.Add(-1)
		it := s.items[i]
		calls[i] = it.end
		if it.polite {
			timer := time.NewTimer(it.call)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				calls[i] = endCut
				if i%2 == 0 {
					return -1, context.Cause(ctx)
				}
				return -1, ctx.Err()
			}
		} else {
			time.Sleep(it.call)
		}
		if it.end == endFail && s.exact && ctx.Err() == nil {
			return -1, fmt.Errorf("s[%d]: %w: %w", i, check.ErrBoom, context.Canceled) // it is not the cancel of ctx
		}
		if it.end == endFail {
			return -1, fmt.Errorf("s[%d]: %w", i, check.ErrBoom)
		}
		finish(it.end)
		return 100 + i, nil
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() {
			if n := running.Load(); n != 0 || inItems.Load() {
				t.Errorf("after the range, %d calls run, and items runs: %v", n, inItems.Load())
			}
			if v := recover(); (v != nil) != (s.leaveBy == endPanic && s.leaveAt > 0 && len(out.results) == s.leaveAt) {
				t.Errorf("the panic %v left the range", v)
			}
			out.returned = time.Since(start)
		}()
		stream := tick.Stream[int, int]
		if s.byEnd {
			stream = tick.StreamUnordered[int, int]
		}
		s.read(ctx, t, stream(ctx, s.limit, "s", items, f), &out, &inBody)
	}()
	<-done

	for _, p := range reports.Panics() {
		i := 0
		if _, err := fmt.Sscanf(p.Task, "s[%d]", &i); err != nil {
			t.Errorf("the panic of %q", p.Task)
		}
		out.reported = append(out.reported, i)
	}
	slices.Sort(out.reported)
	for i := range began {
		if began[i] {
			out.calls = append(out.calls, calls[i])
		}
	}
	if int(starts.Load()) != len(out.calls) || starts.Load() != ends.Load() {
		t.Errorf("the hook saw %d starts and %d ends of %d calls", starts.Load(), ends.Load(), len(out.calls))
	}
	return out, began
}

// read is the loop of the script over seq.
func (s script) read(ctx context.Context, t *testing.T, seq iter.Seq2[int, error], out *outcome, inBody *atomic.Bool) { //nolint:gocritic // as in run
	t.Helper()
	start := time.Now()
	for v, err := range seq {
		if inBody.Swap(true) || out.failure != "" {
			t.Error("the body ran twice at once, or after an error")
		}
		at := len(out.results)
		if err != nil {
			if v != 0 {
				t.Errorf("got the value %d with the error %v", v, err)
			}
			out.failure, out.failedAt = s.describe(ctx, t, err, at), time.Since(start)
			inBody.Store(false)
			continue
		}
		if !s.byEnd && v != 100+at || slices.Contains(out.order, v-100) {
			t.Errorf("got %d as result %d, after %v", v, at, out.order)
		}
		out.results, out.order = append(out.results, time.Since(start)), append(out.order, v-100)
		time.Sleep(s.items[at].read)
		inBody.Store(false)
		if at+1 == s.leaveAt {
			if s.leaveBy == endOK {
				break
			}
			finish(s.leaveBy)
		}
	}
}

// finish ends a function of the script.
func finish(how int) {
	switch how {
	case endPanic:
		panic("script")
	case endGoexit:
		runtime.Goexit()
	}
}

// describe names err as expect does.
func (s script) describe(ctx context.Context, t *testing.T, err error, at int) string { //nolint:gocritic // as in run
	t.Helper()
	if p, ok := errors.AsType[*tick.PanicError](err); ok {
		return strings.NewReplacer("s[", "panic ", "]", "").Replace(p.Task)
	}
	for _, kind := range []struct {
		target error
		name   string
	}{{check.ErrBoom, "fail"}, {tick.ErrGoexit, "goexit"}, {tick.ErrNotStarted, "not started"}} {
		if !errors.Is(err, kind.target) {
			continue
		}
		item := at
		if s.byEnd {
			_, rest, _ := strings.Cut(err.Error(), "s[")
			_, _ = fmt.Sscan(strings.SplitN(rest, "]", 2)[0], &item)
		}
		if !strings.Contains(err.Error(), fmt.Sprintf("s[%d]", item)) {
			t.Errorf("the error %q does not name item %d", err, item)
		}
		if kind.name == "not started" && (!errors.Is(err, ctx.Err()) || !errors.Is(err, errScriptStop)) {
			t.Errorf("the error %q does not match the context", err)
		}
		return fmt.Sprint(kind.name, " ", item)
	}
	if !errors.Is(err, context.Canceled) || !errors.Is(err, errScriptStop) {
		t.Errorf("got the error %q, want the cancel", err)
	}
	return fmt.Sprint("cancel ", at)
}

// allowed checks an outcome with events at the same time. Their order is then
// open, so there are several right outcomes.
func (s script) allowed(t *testing.T, out outcome, began []bool) { //nolint:gocritic // as in run
	t.Helper()
	read := len(out.results)
	ended := map[int]int{} // how each call that began ended
	var panics []int
	for i, n := 0, 0; i < len(began); i++ {
		if began[i] {
			ended[i] = out.calls[n]
			n++
		}
	}
	for _, i := range out.order {
		if how, ok := ended[i]; !ok || how != endOK {
			t.Errorf("the reader got result %d of a call that ended with %d", i, how)
		}
	}
	accepted := out.given
	var failed, by int
	var kind string
	if cut := strings.LastIndexByte(out.failure, ' '); cut > 0 {
		kind = out.failure[:cut]
		_, _ = fmt.Sscan(out.failure[cut+1:], &by)
		failed = by
	}
	at := read // the item that failed, or that a cancel or a panic cut
	if s.byEnd && kind != "cancel" {
		at = failed
	}
	how, ran := ended[at]
	wasCut := !ran || how == endCut
	if s.byEnd && kind == "cancel" { // the error does not say which one
		wasCut = slices.Contains(out.calls, endCut)
		ran = wasCut
	}
	switch kind {
	case "":
		if left := s.leaveAt > 0 && read == s.leaveAt; !left && (read != len(s.items) || s.end != endOK) {
			t.Errorf("the stream ended without an error after %d results of %d", read, len(s.items))
		}
	case "fail":
		if how != endFail {
			t.Errorf("failure %d, but the call ended with %d", failed, how)
		}
	case "goexit":
		if how != endGoexit && s.end != endGoexit && s.stopped != endGoexit {
			t.Errorf("Goexit %d, but the call ended with %d", failed, how)
		}
	case "panic":
		if !s.byEnd && (failed < read || (failed > read && !wasCut)) {
			t.Errorf("panic %d in place of call %d, which ended with %d", failed, read, how)
		}
	case "cancel", "not started":
		if s.cancelAt == never || !wasCut || read >= accepted || (kind == "cancel") != ran {
			t.Errorf("%s, but call %d ended with %d, and ctx ends at %v", out.failure, read, how, s.cancelAt)
		}
	}
	// The reader or the hook gets each panic, and not both.
	for i, how := range ended {
		if how == endPanic {
			panics = append(panics, i)
		}
	}
	slices.Sort(panics)
	seen := slices.Clone(out.reported)
	if kind == "panic" {
		seen = append(seen, by)
		slices.Sort(seen)
	}
	if len(seen) > 0 && seen[len(seen)-1] > slices.Max(append(slices.Collect(maps.Keys(ended)), -1)) { // the one of items
		if s.end != endPanic && s.stopped != endPanic && s.stopped != endAgain {
			t.Error("a panic of items, which does not panic")
		}
		seen = seen[:len(seen)-1]
	}
	if !slices.Equal(seen, panics) {
		t.Errorf("the panics %v were seen, want %v", seen, panics)
	}
}

func (s script) check(t *testing.T) { //nolint:gocritic // as in run
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		got, began := s.run(t)
		s.allowed(t, got, began)
		if s.exact {
			if want := s.expect(); fmt.Sprintf("%+v", got) != fmt.Sprintf("%+v", want) {
				t.Errorf("got  %+v\nwant %+v", got, want)
			}
		}
		if t.Failed() {
			t.Logf("the script: %+v", s)
		}
	})
}

// FuzzStream compares a stream with a reference that has no concurrency.
func FuzzStream(f *testing.F) {
	f.Add([]byte{1, 1, 5}) // five items with limit 2
	f.Fuzz(func(t *testing.T, data []byte) { newScript(data).check(t) })
}

// FuzzStreamUnordered does the same for a stream that is not in order.
func FuzzStreamUnordered(f *testing.F) {
	f.Add([]byte{1, 1, 5})
	f.Fuzz(func(t *testing.T, data []byte) {
		s := newScript(data)
		s.byEnd = true
		s.check(t)
	})
}

// TestStreamScripts does what FuzzStream does, in each run of the tests.
func TestStreamScripts(t *testing.T) { randomScripts(t, false) }

// TestUnorderedScripts does what FuzzStreamUnordered does.
func TestUnorderedScripts(t *testing.T) { randomScripts(t, true) }

func randomScripts(t *testing.T, byEnd bool) {
	t.Helper()
	rng := rand.New(rand.NewPCG(3, 4))
	for range 3000 {
		data := make([]byte, 64)
		for i := range data {
			data[i] = byte(rng.Uint32())
		}
		s := newScript(data)
		s.byEnd = byEnd
		s.check(t)
		if t.Failed() {
			t.Fatalf("data %v", data)
		}
	}
}
