package guard_test

import (
	"context"
	"testing"
	"time"

	"github.com/leonardomso/tick/guard"
	"github.com/leonardomso/tick/internal/check"
)

func TestTimeout(t *testing.T) {
	check.Bubble(t, "ends the context", func(t *testing.T) {
		start := time.Now()
		_, err := guard.Timeout(time.Second, check.UntilCanceled)(t.Context())
		check.Is(t, err, context.DeadlineExceeded)
		check.Elapsed(t, start, time.Second)
	})
	check.Bubble(t, "names the deadline when the task returns its own error", func(t *testing.T) {
		_, err := guard.Timeout(time.Second, func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, check.ErrBoom })(t.Context())
		check.Is(t, err, context.DeadlineExceeded)
		check.Is(t, err, check.ErrBoom)
	})
	check.Bubble(t, "leaves other results alone", func(t *testing.T) {
		v, err := guard.Timeout(time.Second, check.After(2*time.Second))(t.Context())
		if v != 1 || err != nil {
			t.Fatalf("got %d, %v", v, err)
		}
		if _, err := guard.Timeout(time.Second, check.Failure(check.ErrBoom))(t.Context()); err != check.ErrBoom {
			t.Fatalf("got %v", err)
		}
	})
	check.Bubble(t, "a cancel of the parent is not a timeout", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := guard.Timeout(time.Second, check.UntilCanceled)(ctx)
		check.NotIs(t, err, context.DeadlineExceeded)
	})
}

func TestTimeoutWhenParentEndsToo(t *testing.T) {
	deaf := func(context.Context) (int, error) { time.Sleep(3 * time.Second); return 0, check.ErrBoom }
	check.Bubble(t, "a cancel after the timeout does not hide it", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(2*time.Second, cancel)
		_, err := guard.Timeout(time.Second, deaf)(ctx)
		check.Is(t, err, context.DeadlineExceeded)
		check.Is(t, err, check.ErrBoom)
	})
	check.Bubble(t, "a later deadline does not hide it", func(t *testing.T) {
		_, err := guard.Timeout(time.Second, deaf)(ctx0(t, 2*time.Second))
		check.Is(t, err, context.DeadlineExceeded)
	})
	check.Bubble(t, "an earlier deadline is not the timeout", func(t *testing.T) {
		if _, err := guard.Timeout(2*time.Second, deaf)(ctx0(t, time.Second)); err != check.ErrBoom {
			t.Fatalf("got %v, want the error itself", err)
		}
	})
	check.Bubble(t, "an earlier cancel is not the timeout", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(time.Second, cancel)
		if _, err := guard.Timeout(2*time.Second, deaf)(ctx); err != check.ErrBoom {
			t.Fatalf("got %v, want the error itself", err)
		}
	})
}
