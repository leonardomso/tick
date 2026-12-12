package contest_test

import (
	"context"
	"errors"
	"testing"

	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/contest"
	"github.com/leonardomso/tick/internal/core"
)

// The public names cannot end a context between the last copy and Result, so
// this test uses the contest itself.
func TestCancelAfterTheLastCopy(t *testing.T) {
	open := func(t *testing.T) (*contest.Contest[int], context.CancelFunc) {
		t.Helper()
		ctx, cancel := context.WithCancel(t.Context())
		c := &contest.Contest[int]{}
		c.Open(ctx, "c")
		t.Cleanup(c.Cancel)
		if !c.Begin() {
			t.Fatal("the contest has ended before it began")
		}
		return c, cancel
	}

	t.Run("cut nothing, so it is not in the error", func(t *testing.T) {
		c, cancel := open(t)
		c.Run(0, check.Failure(check.ErrBoom))
		cancel()
		_, err := c.Result()
		check.Is(t, err, check.ErrBoom)
		check.NotIs(t, err, context.Canceled)
	})

	t.Run("cut a copy that failed after it", func(t *testing.T) {
		c, cancel := open(t)
		c.Run(0, func(context.Context) (int, error) { cancel(); return 0, check.ErrBoom })
		_, err := c.Result()
		check.Is(t, err, check.ErrBoom)
		check.Is(t, err, context.Canceled)
	})

	t.Run("cut a copy that never started", func(t *testing.T) {
		c, cancel := open(t)
		c.Run(0, check.Failure(check.ErrBoom))
		cancel()
		if c.Begin() {
			t.Fatal("a copy began after the cancel")
		}
		c.Skip(1)
		_, err := c.Result()
		check.Is(t, err, check.ErrBoom)
		check.Is(t, err, context.Canceled)
		check.NotIs(t, err, core.ErrNotStarted)
	})

	t.Run("a cause is in the error too", func(t *testing.T) {
		cause := errors.New("stop")
		ctx, cancel := context.WithCancelCause(t.Context())
		c := &contest.Contest[int]{}
		c.Open(ctx, "c")
		defer c.Cancel()
		c.Begin()
		c.Run(0, func(ctx context.Context) (int, error) { cancel(cause); return 0, ctx.Err() })
		_, err := c.Result()
		check.Is(t, err, context.Canceled)
		check.Is(t, err, cause)
	})
}
