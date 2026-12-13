package combine_test

import (
	"context"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/batch"
	"github.com/leonardomso/tick/guard"
	"github.com/leonardomso/tick/internal/check"
)

// A number such as 10 is a time of 10ns. tick refuses it, because the unit is missing.
func TestTimeWithoutUnit(t *testing.T) {
	inGroup := func(start func(*tick.Group)) {
		_, err := tick.Run(t.Context(), 1, func(_ context.Context, g *tick.Group) (tick.None, error) {
			start(g)
			return tick.None{}, nil
		})
		if err != nil {
			panic(err)
		}
	}
	stop := func(context.Context) error { return tick.ErrStop }
	echo := func(_ context.Context, items []int) ([]int, error) { return items, nil }

	for name, create := range map[string]func(time.Duration){
		"batch.Policy.MaxWait": func(d time.Duration) {
			batch.New("b", echo, batch.Policy{MaxSize: 1, MaxWait: d, Limit: 1})
		},
		"guard.RatePolicy.Per": func(d time.Duration) {
			guard.NewRateLimiter(guard.RatePolicy{Count: 1, Per: d, Burst: 1})
		},
		"guard.BreakerPolicy.Cooldown": func(d time.Duration) {
			guard.NewBreaker(guard.BreakerPolicy{Failures: 1, Cooldown: d})
		},
		"guard.RetryPolicy.Backoff.Min": func(d time.Duration) {
			guard.Retry(guard.RetryPolicy{Attempts: 1, Backoff: tick.Backoff{Min: d}}, check.Value(1))
		},
		"guard.RetryPolicy.Backoff.Max": func(d time.Duration) {
			guard.Retry(guard.RetryPolicy{Attempts: 1, Backoff: tick.Backoff{Max: d}}, check.Value(1))
		},
		"the delay of guard.Hedge": func(d time.Duration) { guard.Hedge(d, 1, check.Value(1)) },
		"the interval of Every": func(d time.Duration) {
			inGroup(func(g *tick.Group) { tick.Every(g, "e", d, tick.RestartPolicy{}, stop) })
		},
		"RestartPolicy.Backoff.Min": func(d time.Duration) {
			inGroup(func(g *tick.Group) { tick.Loop(g, "l", tick.RestartPolicy{Backoff: tick.Backoff{Min: d}}, stop) })
		},
		"RestartPolicy.Backoff.Max": func(d time.Duration) {
			inGroup(func(g *tick.Group) { tick.Loop(g, "l", tick.RestartPolicy{Backoff: tick.Backoff{Max: d}}, stop) })
		},
		"RestartPolicy.ResetAfter": func(d time.Duration) {
			inGroup(func(g *tick.Group) { tick.Loop(g, "l", tick.RestartPolicy{ResetAfter: d}, stop) })
		},
	} {
		t.Run(name, func(t *testing.T) {
			check.Panics(t, func() { create(1) })
			check.Panics(t, func() { create(time.Microsecond - 1) })
			create(time.Microsecond)
		})
	}
}
