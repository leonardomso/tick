package core

import (
	"context"
	"math"
	"math/rand/v2"
	"time"
)

// Backoff is the wait between two attempts. It starts at Min and doubles each
// time, up to Max. Each wait is then shortened by a random part of up to one
// half, so that many callers do not retry at the same moment.
type Backoff struct {
	Min time.Duration // 0 means no wait
	Max time.Duration // 0 means no maximum
}

// Delay returns the wait of b after the nth failure, counted from 1.
func Delay(b Backoff, n int) time.Duration {
	if b.Min <= 0 {
		return 0
	}
	highest := b.Max
	if highest <= 0 {
		highest = math.MaxInt64
	}
	d := min(b.Min, highest)
	for range n - 1 {
		if d > highest/2 {
			d = highest
			break
		}
		d *= 2
	}
	return d - rand.N(d/2+1) //nolint:gosec // only spreads the load
}

// CheckBackoff panics if a time of b has no unit. policy is the name of its policy.
func CheckBackoff(policy string, b Backoff) {
	CheckTime(policy+".Backoff.Min", b.Min)
	CheckTime(policy+".Backoff.Max", b.Max)
}

// Sleep waits for d, and reports false if ctx ended.
func Sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// AddSaturated returns a + b, or the nearest int64 if that overflows.
func AddSaturated(a, b int64) int64 {
	switch {
	case b > 0 && a > math.MaxInt64-b:
		return math.MaxInt64
	case b < 0 && a < math.MinInt64-b:
		return math.MinInt64
	}
	return a + b
}
