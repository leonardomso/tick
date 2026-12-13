package loop_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

// script reads the choices of a random loop from the input of the fuzz test. After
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

// pause has its own bit in the nanoseconds, so a cancel never comes together with
// another event.
func (s *script) pause() time.Duration {
	s.ops++
	return time.Duration(s.below(8))*time.Second + time.Duration(1)<<s.ops
}

// How a call ends.
const (
	callOK = iota
	callStops
	callFails
	callPanics
	callExits
	callUntilCancel
	callEnds
)

type call struct {
	took     time.Duration
	how      int
	endPanic bool // TaskEnd panics after it
}

// reference follows a loop. The backoff is random, so it does not say when a call
// comes, but whether it may come now.
type reference struct {
	interval time.Duration // 0 for Loop
	policy   tick.RestartPolicy
	cancel   time.Duration // 0 for never
	calls    []call

	next        int           // index of the next call
	due         time.Duration // due time of the last call of Every
	first, last time.Duration // the next call comes between them
	end         time.Duration // of the last call
	panics      int
	lastPanic   time.Duration
	reports     int
	over        bool
	result      []error // the error of Run matches each of them
	panicked    bool    // the error of Run is a panic
}

// begin checks the time of a call.
func (r *reference) begin(t *testing.T, at time.Duration) call {
	t.Helper()
	if r.over || (r.cancel > 0 && at > r.cancel) {
		t.Fatalf("call %d at %v, after the end", r.next, at)
	}
	if at < r.first || at > r.last {
		t.Errorf("call %d at %v, want it between %v and %v", r.next, at, r.first, r.last)
	}
	if r.interval > 0 {
		if at%r.interval != 0 || (at <= r.due && r.next > 0) {
			t.Errorf("call %d at %v, which is no new due time", r.next, at)
		}
		r.due = at
	}
	c := call{how: callStops}
	if r.next < len(r.calls) {
		c = r.calls[r.next]
	}
	r.next++
	return c
}

// ended decides what comes after a call that ended at the time at.
func (r *reference) ended(c call, at time.Duration) {
	r.end = at
	ended := r.cancel > 0 && at > r.cancel || c.how == callUntilCancel
	backoff := time.Duration(0)
	switch {
	case c.how == callFails:
		r.over, r.result, r.panicked = true, []error{check.ErrBoom}, c.endPanic
		return
	case c.how == callExits:
		r.over, r.result, r.panicked = true, []error{tick.ErrGoexit}, c.endPanic
		return
	case c.how == callPanics || c.endPanic:
		if r.policy.ResetAfter > 0 && at-r.lastPanic >= r.policy.ResetAfter {
			r.panics = 0
		}
		r.lastPanic = at
		r.panics++
		if r.panics > r.policy.MaxPanics {
			r.over, r.panicked = true, true
			return
		}
		r.reports++
		if c.how == callPanics && c.endPanic {
			r.reports++
		}
		backoff = r.policy.Backoff.Min << (r.panics - 1)
	}
	if c.how == callStops || ended {
		r.over = true
		return
	}
	r.first, r.last = at+backoff-backoff/2, at+backoff
	if r.interval > 0 {
		r.first, r.last = r.nextDue(r.first), r.nextDue(r.last)
	}
}

// nextDue is the first new due time that is not before at.
func (r *reference) nextDue(at time.Duration) time.Duration {
	due := r.due + r.interval
	for due < at {
		due += r.interval
	}
	return due
}

// FuzzLoop runs a random Loop or Every, and compares each call, the reports and the
// error with the reference.
func FuzzLoop(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte("\x01\x02\x01\x01\x00\x05\x03\x00\x01\x01\x02\x00\x03\x01"))
	f.Fuzz(func(t *testing.T, data []byte) {
		synctest.Test(t, func(t *testing.T) { fuzzLoop(t, &script{data: data}) })
	})
}

func fuzzLoop(t *testing.T, s *script) {
	t.Helper()
	r := &reference{interval: time.Duration(s.below(4)) * time.Second}
	r.policy = tick.RestartPolicy{
		MaxPanics:  s.below(5),
		Backoff:    tick.Backoff{Min: time.Duration(s.below(3)) * time.Second},
		ResetAfter: time.Duration(s.below(3)) * 4 * time.Second,
	}
	r.lastPanic = -time.Hour
	if s.below(2) == 1 {
		r.cancel = 2*time.Second*time.Duration(s.below(16)) + s.pause()
	}
	for range s.below(20) {
		c := call{took: s.pause(), how: s.below(callEnds), endPanic: s.below(6) == 5}
		if c.how == callUntilCancel && r.cancel == 0 {
			c.how = callOK
		}
		r.calls = append(r.calls, c)
	}

	var reports check.Reports
	hook := reports.Hook()
	var now call
	begin := time.Now()
	hook.TaskEnd = func(context.Context, tick.TaskInfo, error) {
		r.ended(now, time.Since(begin))
		if now.endPanic {
			panic("end")
		}
	}
	ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), hook))
	defer cancel()
	if r.cancel > 0 {
		time.AfterFunc(r.cancel, cancel)
	}
	body := func(ctx context.Context) error {
		now = r.begin(t, time.Since(begin))
		time.Sleep(now.took)
		switch now.how {
		case callStops:
			return fmt.Errorf("enough: %w", tick.ErrStop)
		case callFails:
			return check.ErrBoom
		case callPanics:
			panic("p")
		case callExits:
			runtime.Goexit()
		case callUntilCancel:
			<-ctx.Done()
			return fmt.Errorf("stopped: %w", ctx.Err())
		}
		return nil
	}
	_, err := tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (check.None, error) {
		if r.interval > 0 {
			tick.Every(g, "l", r.interval, r.policy, body)
		} else {
			tick.Loop(g, "l", r.policy, body)
		}
		return check.None{}, nil
	})

	took := time.Since(begin)
	if want := max(r.end, r.cancel); took != r.end && (r.over || took != want) {
		t.Errorf("ended at %v, want %v", took, want)
	}
	if !r.over && (r.cancel == 0 || took < r.cancel) {
		t.Errorf("ended at %v without a reason", took)
	}
	if reports.Count() != r.reports {
		t.Errorf("%d reports, want %d", reports.Count(), r.reports)
	}
	if err != nil && !r.panicked && len(r.result) == 0 {
		t.Errorf("got %v, want no error", err)
	}
	for _, want := range r.result {
		check.Is(t, err, want)
	}
	if _, ok := errors.AsType[*tick.PanicError](err); ok != r.panicked {
		t.Errorf("got %v, want a panic: %v", err, r.panicked)
	}
	if t.Failed() {
		t.Logf("interval %v, policy %+v, cancel at %v, calls %+v", r.interval, r.policy, r.cancel, r.calls)
	}
}
