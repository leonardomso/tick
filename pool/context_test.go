package pool_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/pool"
)

type tenant struct{}

// TestContextOfATask checks that the context of a task ends as one of
// context.WithCancelCause does, whatever the task has asked before.
func TestContextOfATask(t *testing.T) {
	errGone := errors.New("the client is gone")
	looks := map[string]func(context.Context){
		"nothing":             func(context.Context) {},
		"Err":                 func(ctx context.Context) { _ = ctx.Err() },
		"Done":                func(ctx context.Context) { _ = ctx.Done() },
		"Cause":               func(ctx context.Context) { _ = context.Cause(ctx) },
		"a child":             func(ctx context.Context) { context.AfterFunc(ctx, func() {}) },
		"two looks at a time": func(ctx context.Context) { go func() { _ = ctx.Done() }(); _ = ctx.Done() },
	}
	for name, look := range looks {
		// ended checks ctx after its end.
		ended := func(t *testing.T, ctx context.Context, err, cause error) {
			t.Helper()
			check.Is(t, ctx.Err(), err)
			check.Is(t, context.Cause(ctx), cause)
			<-ctx.Done()
			child, cancel := context.WithTimeout(ctx, time.Hour)
			defer cancel()
			check.Is(t, child.Err(), err)
			check.Is(t, context.Cause(child), cause)
			check.Is(t, ctx.Err(), err) // and it stays so
			if ctx.Value(tenant{}) != "a" {
				t.Error("the context has lost its value")
			}
		}
		parent := func(t *testing.T) (context.Context, context.CancelCauseFunc) {
			t.Helper()
			return context.WithCancelCause(context.WithValue(t.Context(), tenant{}, "a"))
		}
		check.Bubble(t, name+", and then the caller cancels", func(t *testing.T) {
			p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
			defer check.Shutdown(t, p)
			ctx, cancel := parent(t)
			_, _ = p.Go(ctx, func(ctx context.Context) (int, error) {
				look(ctx)
				check.Nil(t, ctx.Err())
				cancel(errGone)
				synctest.Wait()
				ended(t, ctx, context.Canceled, errGone)
				return 0, nil
			}).Wait()
		})
		check.Bubble(t, name+", and then Shutdown cancels", func(t *testing.T) {
			p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
			ctx, cancel := parent(t)
			defer cancel(nil)
			task := p.Go(ctx, func(ctx context.Context) (int, error) {
				look(ctx)
				check.Nil(t, ctx.Err())
				time.Sleep(time.Second)
				ended(t, ctx, context.Canceled, pool.ErrClosed)
				cancel(errGone) // too late to be the reason
				ended(t, ctx, context.Canceled, pool.ErrClosed)
				return 0, nil
			})
			synctest.Wait()
			late, stop := context.WithTimeout(t.Context(), time.Millisecond)
			defer stop()
			check.Nil(t, p.Shutdown(late))
			_, err := task.Wait()
			check.Nil(t, err)
		})
		check.Bubble(t, name+", and then the task ends", func(t *testing.T) {
			p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
			ctx, cancel := parent(t)
			defer cancel(nil)
			var kept context.Context
			_, err := p.Go(ctx, func(ctx context.Context) (int, error) { look(ctx); kept = ctx; return 0, nil }).Wait()
			check.Nil(t, err)
			ended(t, kept, context.Canceled, context.Canceled)
			cancel(errGone)
			ended(t, kept, context.Canceled, context.Canceled)
			check.Shutdown(t, p)
		})
	}
}
