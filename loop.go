package tick

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"
)

// ErrStop is returned by the function of a [Loop] to end the loop without an
// error.
var ErrStop = errors.New("tick: stop the loop")

// RestartPolicy says how a [Loop] continues after a panic.
type RestartPolicy struct {
	// MaxPanics is how many panics the loop survives. The next one fails the
	// group. 0 means that the first panic does.
	MaxPanics int
	// Backoff is the wait after a panic.
	Backoff Backoff
	// ResetAfter sets the count of panics back to 0 when this much time has
	// passed since the last one. 0 means never.
	ResetAfter time.Duration
}

// Loop starts a task in g that calls f again and again, until the context of g
// ends or f returns [ErrStop]. Both are a normal end.
//
// If f panics, the panic is reported through [Hook.Panicked] or the log, and
// the loop continues after a backoff. After too many panics it fails the group.
// Any other error from f fails the group at once, as for every task; wrap f
// with [Retry] if some errors are expected.
//
// A loop holds one slot of the group until it ends, so the limit of the group
// must leave room for it. f should block until it has work, since the loop does
// not wait between calls. The [Hook] sees each call of f as a task.
//
// Loop panics if policy.MaxPanics is below 0.
func Loop(g *Group, name string, policy RestartPolicy, f func(context.Context) error) {
	loop(g, name, policy, f, func() (func(context.Context, time.Duration), func()) {
		return func(ctx context.Context, backoff time.Duration) { sleep(ctx, backoff) }, func() {}
	})
}

// Every is like [Loop], but calls f at a fixed interval. The first call is at
// once. The later ones are due at start + n*interval, so the schedule does not
// drift, however long f takes.
//
// Calls never overlap. If a call runs past the next due time, the missed times
// are skipped, and the next call is at the next due time that is still ahead.
// After a panic, the next call is at the first due time once the backoff has
// passed.
//
// ErrStop, a cancel, other errors, the count of panics and the reports are the
// same as for [Loop]. Like a loop, it holds one slot of the group until it ends.
//
// Every panics if interval is 0 or below, or if policy.MaxPanics is below 0.
func Every(g *Group, name string, interval time.Duration, policy RestartPolicy, f func(context.Context) error) {
	if interval <= 0 {
		panic(fmt.Sprintf("tick: interval must be positive, got %v", interval))
	}
	loop(g, name, policy, f, func() (func(context.Context, time.Duration), func()) {
		s := schedule{interval: interval, start: time.Now()}
		return s.wait, s.stop
	})
}

// schedule holds the due times of [Every]. It lives in the goroutine of the
// loop, so it needs no lock. The due time of call n is start + n*interval, and
// n is the number of the call that ran last.
type schedule struct {
	interval time.Duration
	start    time.Time
	n        int64
	timer    *time.Timer // one for the whole run
}

// wait blocks until the next call is due, or until ctx ends. backoff is the
// least wait, after a panic.
func (s *schedule) wait(ctx context.Context, backoff time.Duration) {
	interval := int64(s.interval)
	earliest := satAdd(int64(time.Since(s.start)), int64(backoff))
	// The first due time at or after earliest, and always after the last call.
	s.n++
	if earliest > 0 {
		s.n = max(s.n, (earliest-1)/interval+1)
	}
	if s.n > math.MaxInt64/interval { // due in more than 292 years
		<-ctx.Done()
		return
	}
	d := time.Duration(s.n*interval) - time.Since(s.start)
	if d <= 0 {
		return
	}
	if s.timer == nil {
		s.timer = time.NewTimer(d)
	} else {
		s.timer.Reset(d)
	}
	select {
	case <-s.timer.C:
	case <-ctx.Done():
	}
}

func (s *schedule) stop() {
	if s.timer != nil {
		s.timer.Stop()
	}
}

// loop is the body of [Loop] and [Every]. begin runs in the goroutine of the
// loop and returns wait, called after each call of f that did not end the loop
// (with the backoff after a panic, else 0), and end, called when the loop ends.
func loop(g *Group, name string, policy RestartPolicy, f func(context.Context) error, begin func() (wait func(context.Context, time.Duration), end func())) {
	if policy.MaxPanics < 0 {
		panic(fmt.Sprintf("tick: RestartPolicy.MaxPanics must be at least 0, got %d", policy.MaxPanics))
	}
	g.spawn(name, func(ctx context.Context, err *error) {
		wait, end := begin()
		defer end()
		stop := false
		turn := func(ctx context.Context) (none struct{}, err error) {
			err = f(ctx)
			if errors.Is(err, ErrStop) {
				stop, err = true, nil
			}
			return none, err
		}
		var none struct{}
		panics := 0
		var last time.Time
		for ctx.Err() == nil {
			exec(ctx, g.hook, name, single, turn, &none, err)
			if *err == nil {
				if stop {
					return
				}
				wait(ctx, 0)
				continue
			}
			if !panicked(ctx, *err) {
				if echoes(ctx, *err) {
					*err = nil // the normal end of a loop
				}
				return
			}
			now := time.Now()
			if policy.ResetAfter > 0 && now.Sub(last) >= policy.ResetAfter {
				panics = 0
			}
			last = now
			panics++
			if panics > policy.MaxPanics {
				*err = fmt.Errorf("tick: loop gave up after %d panics: %w", panics, *err)
				return
			}
			g.hook.reportAll(ctx, *err)
			*err = nil
			if stop { // the panic came from TaskEnd, after f had asked for the end
				return
			}
			wait(ctx, policy.Backoff.delay(panics))
		}
	})
}
