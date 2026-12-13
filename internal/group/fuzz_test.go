package group_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

// script reads the choices of a random program from the input of a fuzz test. After
// the last byte, each choice is 0.
type script struct {
	data []byte
	ops  int
}

func (s *script) below(n int) int {
	if len(s.data) == 0 {
		return 0
	}
	b := int(s.data[0])
	s.data = s.data[1:]
	return b % n
}

// pause returns up to 7 seconds and a few nanoseconds. Each pause of a program has
// its own bit in the nanoseconds. So two things happen at the same time only if one
// causes the other, and the reference knows the order of all the others.
func (s *script) pause() time.Duration {
	s.ops++
	return time.Duration(s.below(8))*time.Second + time.Duration(1)<<s.ops
}

const maxOps = 24 // so that the nanoseconds stay below a second

// How a function of the user ends.
const (
	endOK = iota
	endA
	endB
	endPanic
	endGoexit
	endings
)

var errA, errB, errOwn, errParent = errors.New("[a]"), errors.New("[b]"), errors.New("[own]"), errors.New("[parent]")

// finish ends a function in the way how.
func finish(how, i int) (int, error) {
	switch how {
	case endA:
		return 0, errA
	case endB:
		return 0, errB
	case endPanic:
		panic(fmt.Sprintf("[p%d]", i))
	case endGoexit:
		runtime.Goexit()
	}
	return i, nil
}

// mark is what the error of task i, which ended in the way how, has in its text.
func mark(how, i int) string {
	return [endings]string{"", "[a]", "[b]", fmt.Sprintf("[p%d]", i), fmt.Sprintf("Goexit: %q", fmt.Sprint("t", i))}[how]
}

// What a task returns after a cancel.
const (
	stopErr   = 1 + iota // ctx.Err()
	stopCause            // the cause
	stopJoins            // ctx.Err() and an error of its own, as a nested RunAll does
	stopWraps            // the same, with a text around it
	stopChoices
)

// refTask is a task, or an item of a Map.
type refTask struct {
	i      int
	took   time.Duration
	how    int
	stops  int // what it returns after a cancel, or 0 if it ignores that
	start  time.Duration
	end    time.Duration // of the function, without a cancel
	ran    bool
	done   bool
	result string // its mark in the error, "echo", "refused" or ""
}

func randomTask(s *script, i int) *refTask {
	return &refTask{i: i, took: s.pause(), how: s.below(endings), stops: s.below(stopChoices)}
}

func (r *refTask) run(ctx context.Context) (int, error) {
	if r.stops == 0 {
		time.Sleep(r.took)
		return finish(r.how, r.i)
	}
	timer := time.NewTimer(r.took)
	defer timer.Stop()
	select {
	case <-timer.C:
		return finish(r.how, r.i)
	case <-ctx.Done():
		switch r.stops {
		case stopErr:
			return 0, ctx.Err()
		case stopCause:
			return 0, context.Cause(ctx)
		case stopJoins:
			return 0, errors.Join(ctx.Err(), errOwn)
		default:
			return 0, fmt.Errorf("nested: %w", errors.Join(errOwn, ctx.Err()))
		}
	}
}

// reference is a group without goroutines. It moves from one event to the next.
type reference struct {
	all     bool // RunAll
	now     time.Duration
	cancel  time.Duration // when the parent context ends, or 0
	running []*refTask
	ended   bool
	failed  bool // a failure ended the context, and not the parent
	cut     bool
	errs    []string
}

// next moves to the next event. It reports false if there is none.
func (r *reference) next(before time.Duration) bool {
	var first *refTask
	if len(r.running) > 0 {
		first = slices.MinFunc(r.running, func(a, b *refTask) int { return cmp.Compare(a.end, b.end) })
	}
	if r.cancel > 0 && r.cancel <= before && (first == nil || r.cancel < first.end) {
		r.now, r.cancel = r.cancel, 0
		r.stop(false)
		return true
	}
	if first == nil || first.end > before {
		return false
	}
	r.now = first.end
	r.end(first, mark(first.how, first.i))
	return true
}

func (r *reference) end(t *refTask, result string) {
	t.done, t.result = true, result
	r.running = slices.DeleteFunc(r.running, func(o *refTask) bool { return o == t })
	r.record(result)
}

// stop ends the context. Tasks that watch it end now.
func (r *reference) stop(failed bool) {
	if r.ended {
		return
	}
	r.ended, r.failed = true, failed
	for _, t := range slices.Clone(r.running) {
		switch t.stops {
		case 0:
		case stopErr, stopCause:
			r.end(t, "echo")
		default:
			r.end(t, errOwn.Error())
		}
	}
}

func (r *reference) record(result string) {
	if result == "" {
		return
	}
	r.cut = r.cut || (r.ended && !r.failed)
	if result == "echo" || result == "refused" {
		return
	}
	panicked := strings.HasPrefix(result, "[p")
	if r.all || panicked || len(r.errs) == 0 {
		r.errs = append(r.errs, result)
	}
	if !r.all || panicked {
		r.stop(true)
	}
}

const never = time.Duration(1) << 60

// start waits for a slot. It reports false if the context ended first.
func (r *reference) start(t *refTask, limit int) bool {
	for !r.ended && len(r.running) >= limit {
		r.next(never)
	}
	if r.ended {
		t.done, t.result = true, "refused"
		r.record("refused")
		return false
	}
	t.ran, t.start, t.end = true, r.now, r.now+t.took
	r.running = append(r.running, t)
	return true
}

// The operations of a body.
const (
	opGo = iota
	opWait
	opSleep
	operations
)

type operation struct {
	kind  int
	task  int
	sleep time.Duration
}

// The ways in which a body ends.
const (
	bodyNil = iota
	bodyOwnError
	bodyPanics
	bodyJoins // the errors of tasks
	bodyWraps // the errors of tasks, joined
	bodyEnds
)

type program struct {
	limit    int
	all      bool
	cancel   time.Duration
	tasks    []*refTask
	ops      []operation
	body     int
	returns  []bool // returns[i]: the error of task i is in the error of the body
	cleanups []int  // how each one ends
}

func randomProgram(s *script) *program {
	p := &program{limit: 1 + s.below(4), all: s.below(2) == 1}
	if s.below(3) == 1 {
		p.cancel = s.pause()
	}
	for range s.below(maxOps - 2) {
		switch kind := s.below(operations + 1); {
		case kind == opWait && len(p.tasks) > 0:
			p.ops = append(p.ops, operation{kind: opWait, task: s.below(len(p.tasks))})
		case kind == opSleep:
			p.ops = append(p.ops, operation{kind: opSleep, sleep: s.pause()})
		default:
			p.ops = append(p.ops, operation{kind: opGo, task: len(p.tasks)})
			p.tasks = append(p.tasks, randomTask(s, len(p.tasks)))
		}
	}
	p.body = s.below(bodyEnds)
	for range p.tasks {
		p.returns = append(p.returns, s.below(2) == 1)
	}
	for range s.below(3) {
		p.cleanups = append(p.cleanups, s.below(endGoexit))
	}
	return p
}

// simulate fills the results of the tasks. It returns the errors, and whether the
// parent context cut work.
func (p *program) simulate() *reference {
	r := &reference{all: p.all, cancel: p.cancel}
	for _, op := range p.ops {
		switch op.kind {
		case opGo:
			r.start(p.tasks[op.task], p.limit)
		case opWait:
			for !p.tasks[op.task].done {
				r.next(never)
			}
		case opSleep:
			until := r.now + op.sleep
			for r.next(until) {
			}
			r.now = until
		}
	}
	switch p.body {
	case bodyOwnError:
		r.record("[body]")
	case bodyPanics:
		r.record("[pb]")
	case bodyJoins, bodyWraps:
		for i, t := range p.tasks { // the body waits for the tasks whose errors it returns
			for p.returns[i] && !t.done {
				r.next(never)
			}
		}
	}
	for len(r.running) > 0 {
		r.next(never)
	}
	return r
}

// execute runs p for real. started has the start of each task, or -1.
func (p *program) execute(t *testing.T) (started []time.Duration, errs []error, err error) {
	started, errs = slices.Repeat([]time.Duration{-1}, len(p.tasks)), make([]error, len(p.tasks))
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	if p.cancel > 0 {
		time.AfterFunc(p.cancel, func() { cancel(errParent) })
	}
	run := tick.Run[int]
	if p.all {
		run = tick.RunAll[int]
	}
	begin := time.Now()
	handles := make([]*tick.Task[int], len(p.tasks))
	_, err = run(ctx, tick.Limit(p.limit), func(_ context.Context, g *tick.Group) (int, error) {
		for i, how := range p.cleanups {
			g.Cleanup("c", func(context.Context) error { _, failure := finish(how, 100+i); return failure })
		}
		for _, op := range p.ops {
			switch op.kind {
			case opGo:
				task := p.tasks[op.task]
				handles[op.task] = g.Go(fmt.Sprint("t", op.task), func(ctx context.Context) (int, error) {
					started[op.task] = time.Since(begin)
					return task.run(ctx)
				})
			case opWait:
				_, _ = handles[op.task].Wait()
			case opSleep:
				time.Sleep(op.sleep)
			}
			synctest.Wait() // the body goes on only when nothing else can happen at this time
		}
		switch p.body {
		case bodyOwnError:
			return 0, errors.New("[body]")
		case bodyPanics:
			panic("[pb]")
		case bodyJoins, bodyWraps:
			var returned []error
			for i, h := range handles {
				if p.returns[i] {
					_, failure := h.Wait()
					returned = append(returned, failure)
				}
			}
			joined := errors.Join(returned...)
			if p.body == bodyWraps && joined != nil {
				joined = fmt.Errorf("body: %w", joined)
			}
			return 0, joined
		}
		return 0, nil
	})
	for i, h := range handles {
		_, errs[i] = h.Wait()
	}
	return started, errs, err
}

// FuzzGroup runs a random body, and compares each task, the time and the error with
// the reference.
func FuzzGroup(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte("\x01\x01\x00\x03\x00\x01\x01\x00\x00\x01\x01\x00\x03\x01\x00"))
	f.Fuzz(func(t *testing.T, data []byte) {
		synctest.Test(t, func(t *testing.T) { fuzzGroup(t, &script{data: data}) })
	})
}

func fuzzGroup(t *testing.T, s *script) {
	t.Helper()
	p := randomProgram(s)
	want := p.simulate()
	begin := time.Now()
	started, errs, err := p.execute(t)
	if got := time.Since(begin); got != want.now {
		t.Errorf("Run took %v, want %v", got, want.now)
	}
	for i, task := range p.tasks {
		if ran := started[i] >= 0; ran != task.ran || (ran && started[i] != task.start) {
			t.Errorf("task %d ran %v at %v, want %v at %v", i, ran, started[i], task.ran, task.start)
		}
		checkResult(t, i, errs[i], task.result)
	}
	for i, how := range slices.Backward(p.cleanups) {
		if how != endOK {
			want.errs = append(want.errs, mark(how, 100+i))
		}
	}
	checkError(t, p, want, errs, err)
	if t.Failed() {
		t.Logf("limit %d, all %v, cancel at %v, body %d %v, cleanups %v", p.limit, p.all, p.cancel, p.body, p.returns, p.cleanups)
		for i, task := range p.tasks {
			t.Logf("task %d: %+v", i, *task)
		}
		t.Logf("operations: %+v\nerrors %q, cut %v\ngot %q", p.ops, want.errs, want.cut, fmt.Sprint(err))
	}
}

// checkResult compares the error of one task.
func checkResult(t *testing.T, i int, err error, want string) {
	t.Helper()
	switch want {
	case "":
		check.Nil(t, err)
	case "refused":
		check.Is(t, err, tick.ErrNotStarted)
		check.Is(t, err, context.Canceled)
	case "echo":
		check.NotIs(t, err, tick.ErrNotStarted)
		if err == nil {
			t.Errorf("task %d has no error, want the cancel", i)
		}
	default:
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("task %d has the error %v, want %s", i, err, want)
		}
	}
}

// checkError compares the error of Run.
func checkError(t *testing.T, p *program, want *reference, errs []error, err error) {
	t.Helper()
	if err == nil {
		if want.cut || len(want.errs) > 0 {
			t.Errorf("got no error, want %q, cut %v", want.errs, want.cut)
		}
		return
	}
	if want.cut {
		check.Is(t, err, context.Canceled)
		check.Is(t, err, errParent)
	}
	if !want.cut && errors.Is(err, errParent) {
		t.Errorf("got the cause of the parent context, but it cut no work: %q", err)
	}
	// The body of Run can return an error that Run itself would not add.
	returned := p.body == bodyJoins || p.body == bodyWraps
	extra := !p.all && returned
	if !want.cut && len(want.errs) == 0 {
		t.Errorf("got %q, want no error", err)
	}
	text := err.Error()
	for _, m := range []string{"[a]", "[b]", "[own]", "[body]", "[pb]"} {
		checkCount(t, text, m, want.errs, extra)
	}
	for i := range errs {
		// A task that a panic canceled can return it as the cause. The body then
		// joins it twice.
		checkCount(t, text, mark(endPanic, i), want.errs, returned)
		checkCount(t, text, mark(endGoexit, i), want.errs, extra)
	}
	for i := range p.cleanups {
		checkCount(t, text, mark(endPanic, 100+i), want.errs, false)
	}
}

// checkCount checks how often m is in text. With extra, more than in want is fine.
func checkCount(t *testing.T, text, m string, want []string, extra bool) {
	t.Helper()
	n := 0
	for _, w := range want {
		if w == m {
			n++
		}
	}
	if got := strings.Count(text, m); got < n || (got > n && !extra) {
		t.Errorf("%s is %d times in the error, want %d: %q", m, got, n, text)
	}
}

// FuzzMap compares a Map with the reference.
func FuzzMap(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte("\x01\x05\x01\x03\x01\x00\x00\x02\x00\x01"))
	f.Fuzz(func(t *testing.T, data []byte) {
		synctest.Test(t, func(t *testing.T) { fuzzMap(t, &script{data: data}) })
	})
}

func fuzzMap(t *testing.T, s *script) {
	t.Helper()
	limit := 1 + s.below(6)
	items := make([]*refTask, s.below(maxOps-2))
	r := &reference{}
	if s.below(3) == 1 {
		r.cancel = s.pause()
	}
	cancelAt := r.cancel
	fails := s.below(3) > 0
	for i := range items {
		items[i] = randomTask(s, i)
		if !fails {
			items[i].how = endOK
		}
	}
	for _, item := range items {
		if !r.start(item, limit) {
			break
		}
	}
	for len(r.running) > 0 {
		r.next(never)
	}

	runs := map[string]func(context.Context, func(context.Context, *refTask) (int, error)) ([]int, error){
		"Map": func(ctx context.Context, f func(context.Context, *refTask) (int, error)) ([]int, error) {
			return tick.Map(ctx, tick.Limit(limit), "t", items, f)
		},
		"ForEach": func(ctx context.Context, f func(context.Context, *refTask) (int, error)) ([]int, error) {
			got := make([]int, len(items))
			err := tick.ForEach(ctx, tick.Limit(limit), "t", items, func(ctx context.Context, item *refTask) (err error) {
				got[item.i], err = f(ctx, item)
				return err
			})
			return got, err
		},
		"ForEachIndex": func(ctx context.Context, f func(context.Context, *refTask) (int, error)) ([]int, error) {
			got := make([]int, len(items))
			err := tick.ForEachIndex(ctx, tick.Limit(limit), "t", len(items), func(ctx context.Context, i int) (err error) {
				got[i], err = f(ctx, items[i])
				return err
			})
			return got, err
		},
	}
	for name, run := range runs {
		ctx, cancel := context.WithCancelCause(t.Context())
		if cancelAt > 0 {
			time.AfterFunc(cancelAt, func() { cancel(errParent) })
		}
		begin := time.Now()
		calls := make([]atomic.Int64, len(items))
		got, err := run(ctx, func(ctx context.Context, item *refTask) (int, error) {
			if at := time.Since(begin); calls[item.i].Add(1) != 1 || !item.ran || at != item.start {
				t.Errorf("%s: item %d started at %v, want %v at %v", name, item.i, at, item.ran, item.start)
			}
			return item.run(ctx)
		})
		if took := time.Since(begin); took != r.now {
			t.Errorf("%s took %v, want %v", name, took, r.now)
		}
		cancel(nil)
		for i, item := range items {
			if item.ran != (calls[i].Load() == 1) {
				t.Errorf("%s: item %d ran %d times, want %v", name, i, calls[i].Load(), item.ran)
			}
		}
		if name == "Map" && err != nil && got != nil {
			t.Errorf("got %v and the error %v", got, err)
		}
		checkItems(t, r, got, err)
	}
}

// checkItems compares the result of a Map with the reference.
func checkItems(t *testing.T, r *reference, got []int, err error) {
	t.Helper()
	if !r.cut && len(r.errs) == 0 {
		check.Nil(t, err)
		for i, v := range got {
			if v != i {
				t.Errorf("result %d is %d", i, v)
			}
		}
		return
	}
	if err == nil {
		t.Fatalf("got no error, want %q, cut %v", r.errs, r.cut)
	}
	if r.cut {
		check.Is(t, err, context.Canceled)
		check.Is(t, err, errParent)
	}
	for _, m := range []string{"[a]", "[b]"} {
		checkCount(t, err.Error(), m, r.errs, false)
	}
	for i := range maxOps {
		checkCount(t, err.Error(), mark(endPanic, i), r.errs, false)
	}
}

// FuzzCollect runs a random body of a Collect or a CollectAll, and compares each
// result with the reference.
func FuzzCollect(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte("\x01\x01\x00\x03\x00\x01\x01\x00\x00\x01\x01\x00\x03\x01\x00"))
	f.Fuzz(func(t *testing.T, data []byte) {
		synctest.Test(t, func(t *testing.T) { fuzzCollect(t, &script{data: data}) })
	})
}

func fuzzCollect(t *testing.T, s *script) {
	t.Helper()
	p := randomProgram(s)
	p.ops = slices.DeleteFunc(p.ops, func(op operation) bool { return op.kind == opWait }) // nobody can wait here
	p.cleanups = nil
	p.body %= bodyJoins
	want := p.simulate()

	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	if p.cancel > 0 {
		time.AfterFunc(p.cancel, func() { cancel(errParent) })
	}
	started := slices.Repeat([]time.Duration{-1}, len(p.tasks))
	begin := time.Now()
	body := func(_ context.Context, c *tick.Collector[int]) error {
		for _, op := range p.ops {
			if op.kind == opSleep {
				time.Sleep(op.sleep)
			} else {
				c.Go(fmt.Sprint("t", op.task), func(ctx context.Context) (int, error) {
					started[op.task] = time.Since(begin)
					return p.tasks[op.task].run(ctx)
				})
			}
			synctest.Wait()
		}
		switch p.body {
		case bodyOwnError:
			return errors.New("[body]")
		case bodyPanics:
			panic("[pb]")
		}
		return nil
	}
	if p.all {
		got, err := tick.CollectAll(ctx, tick.Limit(p.limit), body)
		if len(got) != len(p.tasks) {
			t.Fatalf("got %d results for %d calls", len(got), len(p.tasks))
		}
		errs := make([]error, len(got))
		for i, r := range got {
			errs[i] = r.Err
			checkResult(t, i, r.Err, p.tasks[i].result)
			if r.Err == nil && r.Value != i {
				t.Errorf("task %d has the value %d", i, r.Value)
			}
		}
		checkError(t, p, want, errs, err)
	} else {
		got, err := tick.Collect(ctx, tick.Limit(p.limit), body)
		if err == nil && len(got) != len(p.tasks) || err != nil && got != nil {
			t.Fatalf("got %v and %v for %d calls", got, err, len(p.tasks))
		}
		checkItems(t, want, got, err)
	}
	if took := time.Since(begin); took != want.now {
		t.Errorf("took %v, want %v", took, want.now)
	}
	for i, task := range p.tasks {
		if ran := started[i] >= 0; ran != task.ran || ran && started[i] != task.start {
			t.Errorf("task %d started at %v, want %v at %v", i, started[i], task.ran, task.start)
		}
	}
}

// FuzzGroupOrders has no clock and no reference. Tasks start tasks in their own
// group, from several goroutines, so each run has another order. It checks only
// what is true for every order.
func FuzzGroupOrders(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte("\x01\x02\x03\x01\x02\x01\x05\x06\x07\x00\x01\x02\x03\x04"))
	f.Fuzz(func(t *testing.T, data []byte) {
		synctest.Test(t, func(t *testing.T) { fuzzOrders(t, &script{data: data}) })
	})
}

func fuzzOrders(t *testing.T, s *script) {
	t.Helper()
	limit := 1 + s.below(4)
	run := tick.Run[int]
	if s.below(2) == 1 {
		run = tick.RunAll[int]
	}
	// Frees a full group that waits for itself.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	var accepted, ran, refused, running, panicked atomic.Int64
	var start func(g *tick.Group, depth int) func()
	start = func(g *tick.Group, depth int) func() {
		how, yields, children, spread := s.below(endings+3), s.below(3), 0, s.below(2) == 1
		if depth < 3 {
			children = s.below(4)
		}
		starts := make([]func(), children)
		for i := range starts {
			starts[i] = start(g, depth+1)
		}
		return func() {
			accepted.Add(1)
			task := g.Go("t", func(context.Context) (int, error) {
				ran.Add(1)
				if n := running.Add(1); n > int64(limit) {
					t.Errorf("%d tasks at once, limit %d", n, limit)
				}
				defer running.Add(-1)
				if spread {
					var callers sync.WaitGroup
					for _, f := range starts {
						callers.Go(f)
					}
					callers.Wait()
				} else {
					for _, f := range starts {
						f()
					}
				}
				for range yields {
					runtime.Gosched()
				}
				switch {
				case how == endings:
					cancel()
				case how == endPanic:
					panicked.Add(1)
				case how > endings:
					how = endOK
				}
				return finish(how, 0)
			})
			if _, err := task.WaitContext(canceled()); errors.Is(err, tick.ErrNotStarted) {
				refused.Add(1)
			}
		}
	}
	_, err := run(ctx, tick.Limit(limit), func(_ context.Context, g *tick.Group) (int, error) {
		for range s.below(6) {
			start(g, 0)()
		}
		return 0, nil
	})
	if running.Load() != 0 {
		t.Errorf("Run returned while %d tasks ran", running.Load())
	}
	// A refused task has its error when Go returns, but one that its worker refuses
	// can get it later. So refused can be too low.
	if n := ran.Load() + refused.Load(); n > accepted.Load() || (err == nil && ran.Load() != accepted.Load()) {
		t.Errorf("%d ran and %d were refused of %d, error %v", ran.Load(), refused.Load(), accepted.Load(), err)
	}
	if err != nil {
		if n := strings.Count(err.Error(), "[p0]"); int64(n) != panicked.Load() {
			t.Errorf("%d of %d panics in %q", n, panicked.Load(), err)
		}
	} else if panicked.Load() > 0 {
		t.Errorf("%d panics are lost", panicked.Load())
	}
}

func canceled() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}
