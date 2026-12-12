package tick_test

import (
	"context"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/leonardomso/tick"
)

// A panic must reach somebody even when Run cannot return it, because something
// called runtime.Goexit on its goroutine. It then crashes the process, so this
// test runs itself in a second one.
func TestPanicWithGoexitInRun(t *testing.T) {
	if runtime.GOARCH == "wasm" {
		t.Skip("cannot start a process")
	}
	for _, where := range []string{"body", "cleanup"} {
		t.Run(where, func(t *testing.T) {
			if os.Getenv("TICK_CRASH") == "1" {
				_, _ = tick.Run(t.Context(), 1, func(g *tick.Group) (none, error) {
					_, _ = g.Go("hidden", panicking("do not lose this")).Wait()
					if where == "body" {
						runtime.Goexit()
					}
					g.Cleanup("c", func(context.Context) error { runtime.Goexit(); return nil })
					return none{}, nil
				})
				return
			}
			cmd := exec.Command(os.Args[0], "-test.run=^TestPanicWithGoexitInRun$/^"+where+"$")
			cmd.Env = append(os.Environ(), "TICK_CRASH=1")
			out, err := cmd.CombinedOutput()
			if err == nil || !strings.Contains(string(out), "do not lose this") {
				t.Fatalf("the panic was lost: %v\n%s", err, out)
			}
		})
	}
}

func TestPanicInPanicked(t *testing.T) {
	l := captureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		p := tick.NewPool("p", 1, 1)
		defer shutdown(t, p)
		ctx := tick.WithHook(t.Context(), &tick.Hook{Panicked: func(context.Context, *tick.PanicError) { panic("hook") }})
		task, err := p.TryGo(ctx, panicking("task"))
		wantNil(t, err)
		_, err = task.Wait()
		wantPanicError(t, err, "p", "task")
	})
	if l.count() != 2 {
		t.Fatalf("logged %d panics, want the one of the task and the one of the hook", l.count())
	}
}
