package share_test

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/share"
)

func TestShareLastLeaverGetsAll(t *testing.T) {
	for name, end := range map[string]func(){"panic": func() { panic("end") }, "goexit": runtime.Goexit} {
		check.Bubble(t, "that went wrong beside the cancel: "+name, func(t *testing.T) {
			var r check.Reports
			hook := r.Hook()
			hook.TaskEnd = func(context.Context, tick.TaskInfo, error) { end() }
			s := share.New("s", func(ctx context.Context, _ string) (int, error) { return check.UntilCanceled(ctx) })
			ctx, cancel := context.WithTimeout(tick.WithHook(t.Context(), hook), time.Second)
			defer cancel()
			_, err := s.Do(ctx, "k")
			check.Is(t, err, context.DeadlineExceeded)
			check.NotIs(t, err, tick.ErrNotStarted)
			if name == "goexit" {
				check.Is(t, err, tick.ErrGoexit)
				return
			}
			check.PanicError(t, err, "s", "end")
			if r.Count() != 1 {
				t.Fatalf("reported %d times, want 1", r.Count())
			}
		})
	}

	check.Bubble(t, "but not the panic that canceled it as a new one", func(t *testing.T) {
		var r check.Reports
		s := share.New("s", func(ctx context.Context, _ int) (int, error) { <-ctx.Done(); return 0, context.Cause(ctx) })
		_, err := tick.Run(tick.WithHook(t.Context(), r.Hook()), 2, func(g *tick.Group) (int, error) {
			g.Go("waits", func(ctx context.Context) (int, error) { return s.Do(ctx, 1) })
			g.Go("panics", func(context.Context) (int, error) { time.Sleep(time.Second); panic("p") })
			return 0, nil
		})
		check.PanicError(t, err, "panics", "p")
		if r.Count() != 0 {
			t.Fatalf("reported %d panics that Run returns", r.Count())
		}
	})

	check.Bubble(t, "and the result of a call that ignores the cancel", func(t *testing.T) {
		s := share.New("s", func(context.Context, int) (int, error) { time.Sleep(time.Minute); return 7, nil })
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		got, err := s.Do(ctx, 1)
		check.Nil(t, err)
		check.Elapsed(t, start, time.Minute)
		if got != 7 {
			t.Fatalf("got %d", got)
		}
	})

	check.Bubble(t, "and a panic with the error of the context", func(t *testing.T) {
		check.CaptureLogs(t)
		s := share.New("s", func(ctx context.Context, _ int) (int, error) { <-ctx.Done(); panic(ctx.Err()) })
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := s.Do(ctx, 1)
		check.PanicError(t, err, "s", context.Canceled)
		check.NotIs(t, err, context.Canceled)
	})
}
