package pool_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/pool"
)

func TestDrain(t *testing.T) {
	check.Bubble(t, "waits for the tasks, also those in the queue", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 5})
		for range 3 {
			p.Go(context.Background(), check.After(time.Second))
		}
		start := time.Now()
		check.Nil(t, p.Drain(t.Context()))
		check.Elapsed(t, start, 3*time.Second)
		wantStats(t, p, pool.Stats{Accepted: 3, Completed: 3})
		check.Nil(t, p.Shutdown(t.Context()))
	})

	check.Bubble(t, "returns at its deadline, and cancels nothing", func(t *testing.T) {
		p := pool.New("mail", pool.Policy{Workers: 2, Queue: 5})
		var saw error
		f := func(ctx context.Context) (int, error) {
			time.Sleep(time.Minute)
			saw = errors.Join(saw, ctx.Err())
			return 1, nil
		}
		tasks := make([]*tick.Task[int], 0, 3)
		for range 3 {
			tasks = append(tasks, p.GoKey(t.Context(), "k", f)) // one after the other
		}
		tooLate := errors.New("too late")
		ctx, cancel := context.WithTimeoutCause(t.Context(), time.Second, tooLate)
		defer cancel()
		start := time.Now()
		err := p.Drain(ctx)
		check.Elapsed(t, start, time.Second)
		check.Is(t, err, context.DeadlineExceeded)
		check.Is(t, err, tooLate)
		if want := `pool "mail" still has 1 tasks that run and 2 that wait`; !strings.Contains(err.Error(), want) {
			t.Fatalf("got %q, want %q in it", err, want)
		}
		_, err = p.TryGo(t.Context(), check.Value(1))
		check.Is(t, err, pool.ErrClosed)
		for _, task := range tasks { // they all go on
			_, err := task.Wait()
			check.Nil(t, err)
		}
		check.Nil(t, saw)
		check.Nil(t, p.Drain(t.Context()))
	})

	check.Bubble(t, "leaves a task that ignores its cancel", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1})
		end := make(chan struct{})
		p.Go(t.Context(), func(context.Context) (int, error) { <-end; return 1, nil })
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		check.Is(t, p.Drain(ctx), context.DeadlineExceeded)
		close(end) // only because a bubble wants all goroutines to end
		check.Shutdown(t, p)
	})

	check.Bubble(t, "a Shutdown after it still cancels", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1, Queue: 1})
		p.Go(t.Context(), check.UntilCanceled)
		p.Go(t.Context(), check.Value(1))
		short := func() context.Context {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			t.Cleanup(cancel)
			return ctx
		}
		check.Is(t, p.Drain(short()), context.DeadlineExceeded)
		check.Is(t, p.Shutdown(short()), context.DeadlineExceeded)
		if err := p.Drain(t.Context()); err == nil {
			t.Fatal("Drain hides that a Shutdown cut work")
		}
		wantStats(t, p, pool.Stats{Accepted: 2, Failed: 1, Dropped: 1})
	})

	check.Bubble(t, "refuses the callers that wait", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1})
		release := occupy(p, 1)
		errs := make(chan error, 1)
		go func() { _, err := p.Go(context.Background(), check.Value(1)).Wait(); errs <- err }()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		check.Is(t, p.Drain(ctx), context.DeadlineExceeded)
		check.Is(t, <-errs, pool.ErrClosed)
		release()
		check.Shutdown(t, p)
	})

	check.Bubble(t, "a context that has ended counts only if work remains", func(t *testing.T) {
		ended, cancel := context.WithCancel(t.Context())
		cancel()
		p := pool.New("p", pool.Policy{Workers: 1})
		check.Nil(t, p.Drain(ended))
		p = pool.New("p", pool.Policy{Workers: 1})
		release := occupy(p, 1)
		check.Is(t, p.Drain(ended), context.Canceled)
		release()
		check.Shutdown(t, p)
	})

	check.Bubble(t, "works beside a Shutdown", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 1})
		p.Go(t.Context(), check.After(time.Minute))
		errs := make(chan error, 2)
		go func() { errs <- p.Drain(context.Background()) }()
		go func() { errs <- p.Shutdown(context.Background()) }()
		check.Nil(t, <-errs)
		check.Nil(t, <-errs)
	})
}
