package share_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/share"
)

// A program for FuzzShare: what the function does for each key, and who calls Do.
type (
	program struct {
		keys    [4]behavior // the index is the key; 0 stands for no key
		callers []caller
	}
	behavior struct {
		runs  time.Duration // how long the function runs before it asks or ends
		asks  int           // the key that it then asks for, or 0
		ends  outcome
		obeys bool          // it ends early if it is canceled
		slow  time.Duration // how long it takes to obey
	}
	caller struct {
		key    int
		start  time.Duration
		leaves time.Duration // the end of its context, or 0
	}
)

// outcome is what a Do gives to its caller.
type outcome int

const (
	success outcome = iota
	failure
	panicked
	goexit
	cycle
	canceled
)

type reply struct {
	out outcome
	val int
	at  time.Duration
}

const programUnit = time.Millisecond

// readProgram never gives two events the same time, so the result does not
// depend on the scheduler.
func readProgram(data []byte) program {
	next := func(n int) int {
		if len(data) == 0 {
			return 0
		}
		b := data[0]
		data = data[1:]
		return int(b) % n
	}
	var p program
	for k := 1; k < len(p.keys); k++ {
		p.keys[k] = behavior{
			runs:  time.Duration(1+next(8)) * programUnit,
			asks:  next(len(p.keys)),
			ends:  outcome(next(int(goexit) + 1)),
			obeys: next(3) > 0,
			slow:  time.Duration(1+next(4)) * programUnit,
		}
	}
	for i := range 1 + next(8) {
		c := caller{key: 1 + next(len(p.keys)-1), start: time.Duration(next(16))*programUnit + time.Duration(1+i)}
		if wait := next(16); wait > 0 {
			c.leaves = c.start - time.Duration(1+i) + time.Duration(wait)*programUnit + time.Duration(101+i)
		}
		p.callers = append(p.callers, c)
	}
	return p
}

// model is a simple Share without goroutines: a list of events in the order of
// their time.
type model struct {
	program

	now    time.Duration
	events []event
	calls  map[int]*modelCall
	counts [4]int
}

type event struct {
	at time.Duration
	do func()
}

type modelCall struct {
	key, val int
	waiting  []*modelDo
	last     *modelDo // canceled the call, and waits for its end
	asks     *modelDo // the Do of the call itself
	sleeps   bool
	canceled bool
	ended    bool
}

type modelDo struct {
	call *modelCall
	done func(outcome, int)
}

func (m *model) after(d time.Duration, do func()) {
	m.events = append(m.events, event{m.now + d, do})
}

func (m *model) run() []reply {
	m.calls = map[int]*modelCall{}
	replies := make([]reply, len(m.callers))
	for i, c := range m.callers {
		m.after(c.start, func() {
			d := m.do(nil, c.key, func(out outcome, val int) { replies[i] = reply{out, val, m.now} })
			if c.leaves > 0 {
				m.after(c.leaves-c.start, func() { m.leave(d) })
			}
		})
	}
	for len(m.events) > 0 {
		first := 0
		for i := range m.events {
			if m.events[i].at < m.events[first].at {
				first = i
			}
		}
		e := m.events[first]
		m.events = slices.Delete(m.events, first, first+1)
		m.now = e.at
		e.do()
	}
	return replies
}

func (m *model) do(by *modelCall, key int, done func(outcome, int)) *modelDo {
	c := m.calls[key]
	if by != nil {
		for next := c; next != nil; {
			if next == by {
				done(cycle, 0)
				return nil
			}
			if next.asks == nil {
				break
			}
			next = next.asks.call
		}
	}
	if c == nil {
		m.counts[key]++
		c = &modelCall{key: key, val: key*100 + m.counts[key], sleeps: true}
		m.calls[key] = c
		m.after(m.keys[key].runs, func() { m.wake(c) })
	}
	d := &modelDo{c, done}
	c.waiting = append(c.waiting, d)
	return d
}

// wake is the end of the sleep of c.
func (m *model) wake(c *modelCall) {
	if !c.sleeps { // it obeyed a cancel
		return
	}
	c.sleeps = false
	b := m.keys[c.key]
	switch {
	case b.asks == 0:
		m.end(c, b.ends, c.val)
	case c.canceled:
		m.end(c, canceled, 0)
	default:
		c.asks = m.do(c, b.asks, func(out outcome, _ int) {
			c.asks = nil
			if out == success {
				out = b.ends
			}
			m.end(c, out, c.val)
		})
	}
}

func (m *model) end(c *modelCall, out outcome, val int) {
	if out != success {
		val = 0
	}
	c.ended = true
	if m.calls[c.key] == c {
		delete(m.calls, c.key)
	}
	for _, d := range c.waiting {
		d.done(out, val)
	}
	if c.last != nil {
		c.last.done(out, val)
	}
}

func (m *model) leave(d *modelDo) {
	if d == nil || d.call.ended || d.call.last == d {
		return
	}
	c := d.call
	c.waiting = slices.DeleteFunc(c.waiting, func(x *modelDo) bool { return x == d })
	if len(c.waiting) > 0 {
		d.done(canceled, 0)
		return
	}
	delete(m.calls, c.key)
	c.last, c.canceled = d, true
	switch b := m.keys[c.key]; {
	case c.asks != nil:
		m.leave(c.asks)
	case c.sleeps && b.obeys:
		c.sleeps = false
		m.after(b.slow, func() { m.end(c, canceled, 0) })
	}
}

// outcomeOf fails the test if err breaks the contract.
func outcomeOf(t *testing.T, err error) outcome {
	t.Helper()
	switch {
	case err == nil:
		return success
	case errors.Is(err, share.ErrCycle):
		check.Is(t, err, tick.ErrNotStarted)
		return cycle
	case errors.Is(err, tick.ErrGoexit):
		return goexit
	case errors.Is(err, check.ErrBoom):
		return failure
	case errors.Is(err, context.DeadlineExceeded):
		return canceled
	}
	if _, ok := errors.AsType[*tick.PanicError](err); !ok {
		t.Errorf("got an unknown error %v", err)
	}
	return panicked
}

// runProgram runs p with real Shares. The odd keys and the even keys have a
// Share each. It has no sync.WaitGroup: Go 1.27 keeps 32 bytes for each one that
// is used in a bubble, and a long fuzz run then has no memory left.
func runProgram(t *testing.T, p *program, reports *check.Reports) []reply {
	t.Helper()
	var (
		mu     sync.Mutex
		counts [4]int
		shares [2]*share.Share[int, int]
		live   atomic.Int32
	)
	ends := map[outcome]func(context.Context) (int, error){
		failure:  check.Failure(check.ErrBoom),
		panicked: func(context.Context) (int, error) { panic(new(int)) }, // each panic has its own value
		goexit:   goexitTask,
	}
	f := func(ctx context.Context, key int) (int, error) {
		live.Add(1)
		defer live.Add(-1)
		mu.Lock()
		counts[key]++
		val := key*100 + counts[key]
		mu.Unlock()
		b := p.keys[key]
		timer := time.NewTimer(b.runs)
		defer timer.Stop()
		if b.obeys {
			select {
			case <-timer.C:
			case <-ctx.Done():
				time.Sleep(b.slow)
				return 0, ctx.Err()
			}
		} else {
			<-timer.C
		}
		if b.asks > 0 {
			if _, err := shares[b.asks%2].Do(ctx, b.asks); err != nil {
				return 0, err
			}
		}
		if end := ends[b.ends]; end != nil {
			return end(ctx)
		}
		return val, nil
	}
	for i := range shares {
		shares[i] = share.New(fmt.Sprint("s", i), f)
	}
	start := time.Now()
	replies := make([]reply, len(p.callers))
	done := make(chan struct{})
	for i, c := range p.callers {
		go func() {
			defer func() { done <- struct{}{} }()
			ctx := tick.WithHook(context.Background(), reports.Hook())
			if c.leaves > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithDeadline(ctx, start.Add(c.leaves))
				defer cancel()
			}
			time.Sleep(c.start)
			val, err := shares[c.key%2].Do(ctx, c.key)
			replies[i] = reply{outcomeOf(t, err), val, time.Since(start)}
		}()
	}
	for range p.callers {
		<-done
	}
	if n := live.Load(); n != 0 {
		t.Errorf("%d calls outlive their callers", n)
	}
	return replies
}

func FuzzShare(f *testing.F) {
	f.Add([]byte{})
	// Two keys that ask for each other, with callers that leave.
	f.Add([]byte{3, 2, 0, 1, 1, 2, 1, 0, 1, 1, 0, 0, 0, 0, 0, 5, 0, 0, 5, 1, 1, 9, 0, 2, 0, 1, 4, 3})
	// A chain in which the last key panics, and callers that all leave.
	f.Add([]byte{2, 2, 0, 0, 1, 3, 3, 0, 1, 2, 4, 0, 2, 1, 1, 3, 0, 0, 3, 0, 1, 2, 0, 2, 1, 2, 0, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		synctest.Test(t, func(t *testing.T) {
			p := readProgram(data)
			var reports check.Reports
			got := runProgram(t, &p, &reports)
			want := (&model{program: p}).run()
			for i := range want {
				if got[i] != want[i] {
					t.Errorf("caller %d of %+v:\ngot  %+v\nwant %+v", i, p, got[i], want[i])
				}
				if want[i].out == panicked && reports.Count() == 0 {
					t.Errorf("caller %d got a panic that is not reported", i)
				}
			}
		})
	})
}
