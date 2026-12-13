// Package loop repeats a function in a group.
package loop

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/group"
)

// ErrStop is tick.ErrStop.
var ErrStop = errors.New("tick: stop the loop")

// Policy is tick.RestartPolicy.
type Policy struct {
	// MaxPanics is how many panics the loop survives. The next one fails the
	// group. 0 means that the first panic does.
	MaxPanics int
	// Backoff is the wait after a panic.
	Backoff core.Backoff
	// ResetAfter sets the count of panics back to 0 when this much time has
	// passed since the last one. 0 means never.
	ResetAfter time.Duration
}

// Run is tick.Loop.
func Run(g *group.Group, name string, policy Policy, f func(context.Context) error) {
	loop(g, name, policy, f, func() (func(context.Context, time.Duration), func()) {
		return func(ctx context.Context, backoff time.Duration) { core.Sleep(ctx, backoff) }, func() {}
	})
}

// Every is tick.Every.
func Every(g *group.Group, name string, interval time.Duration, policy Policy, f func(context.Context) error) {
	if interval <= 0 {
		panic(fmt.Sprintf("tick: interval must be positive, got %v", interval))
	}
	core.CheckTime("the interval of Every", interval)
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
	earliest := core.AddSaturated(int64(time.Since(s.start)), int64(backoff))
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

// starter runs in the goroutine of the loop, when the loop starts. It returns two
// functions:
//
//   - wait is called after each call of f that did not end the loop. It gets
//     the backoff after a panic, and else 0.
//   - end is called when the loop ends.
type starter func() (wait func(ctx context.Context, backoff time.Duration), end func())

// loop is the body of [Run] and [Every].
func loop(g *group.Group, name string, policy Policy, f func(context.Context) error, begin starter) {
	if policy.MaxPanics < 0 {
		panic(fmt.Sprintf("tick: RestartPolicy.MaxPanics must be at least 0, got %d", policy.MaxPanics))
	}
	core.CheckBackoff("RestartPolicy", policy.Backoff)
	core.CheckTime("RestartPolicy.ResetAfter", policy.ResetAfter)
	// Extra, because a cancel is a normal end, also if it comes before the first call.
	g.SpawnExtra(name, func(ctx context.Context, err *error) {
		wait, end := begin()
		defer end()
		stop, failed := false, false
		turn := func(ctx context.Context) (none struct{}, err error) {
			err = f(ctx)
			if errors.Is(err, ErrStop) {
				stop = true
				err = core.Without(err, func(e error) bool { return errors.Is(e, ErrStop) })
			}
			meaning := core.MeaningOf(ctx, err)
			failed = meaning == core.NeverRan || meaning == core.Failure
			return none, err
		}
		var none struct{}
		budget := budget{policy: policy}
		for ctx.Err() == nil {
			core.Exec(ctx, g.Hook(), name, core.Single, turn, &none, err)
			switch meaning := core.MeaningOf(ctx, *err); {
			case meaning == core.Success:
				if stop {
					return
				}
				wait(ctx, 0)
				continue
			case meaning == core.Echo:
				*err = core.BesideCancel(ctx, *err) // a cancel is the normal end of a loop, but not a failure beside it
				return
			case failed || meaning != core.NewPanic: // TaskEnd can add a panic to a failure
				return
			}
			if !budget.spend() {
				*err = fmt.Errorf("tick: loop gave up after %d panics: %w", budget.panics, *err)
				return
			}
			core.ReportAll(ctx, g.Hook(), *err)
			*err = nil
			if stop { // the panic came from TaskEnd, after f had asked for the end
				return
			}
			wait(ctx, core.Delay(policy.Backoff, budget.panics))
		}
	})
}

// budget counts the panics of a loop.
type budget struct {
	policy Policy
	panics int
	last   time.Time
}

// spend counts a panic, and reports whether the loop survives it.
func (b *budget) spend() bool {
	now := time.Now()
	if b.policy.ResetAfter > 0 && now.Sub(b.last) >= b.policy.ResetAfter {
		b.panics = 0
	}
	b.last = now
	b.panics++
	return b.panics <= b.policy.MaxPanics
}
