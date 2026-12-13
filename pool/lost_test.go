package pool_test

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/pool"
)

type lost struct {
	task  string
	value any // of the context
	err   error
}

type lostKey struct{}

// lostErrors keeps what the function Lost of its hook gets.
type lostErrors struct {
	mu  sync.Mutex
	all []lost
}

func (l *lostErrors) context(t *testing.T, value any) context.Context {
	t.Helper()
	hook := &tick.Hook{
		Panicked: func(context.Context, *tick.PanicError) {},
		Lost: func(ctx context.Context, task tick.TaskInfo, err error) {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.all = append(l.all, lost{task.Name, ctx.Value(lostKey{}), err})
		},
	}
	return context.WithValue(tick.WithHook(context.Background(), hook), lostKey{}, value)
}

func (l *lostErrors) got() []lost {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.all)
}

// collectUntil collects the garbage until ok reports true.
func collectUntil(t *testing.T, ok func() bool) {
	t.Helper()
	for range 1000 {
		runtime.GC() //nolint:revive // only the collector finds a lost error
		if ok() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("the garbage collector found no such task")
}

func TestLostError(t *testing.T) {
	boom := check.Failure(check.ErrBoom)
	newPool := func(t *testing.T) *pool.Pool {
		t.Helper()
		p := pool.New("mail", pool.Policy{Workers: 2, Queue: 8})
		t.Cleanup(func() { check.Nil(t, p.Shutdown(context.Background())) })
		return p
	}

	// Each of these drops a task whose error nobody has read.
	for name, drop := range map[string]func(ctx context.Context, p *pool.Pool){
		"Go":    func(ctx context.Context, p *pool.Pool) { p.Go(ctx, boom) },
		"TryGo": func(ctx context.Context, p *pool.Pool) { _, _ = p.TryGo(ctx, boom) },
		"GoKey": func(ctx context.Context, p *pool.Pool) { p.GoKey(ctx, 1, boom) },
		"Goexit": func(ctx context.Context, p *pool.Pool) {
			p.Go(ctx, func(context.Context) (int, error) { runtime.Goexit(); return 0, nil })
		},
		"a caller that stopped waiting": func(ctx context.Context, p *pool.Pool) {
			release := make(chan struct{})
			task := p.Go(ctx, func(context.Context) (int, error) { <-release; return 0, check.ErrBoom })
			ended, cancel := context.WithCancel(ctx)
			cancel()
			_, _ = task.WaitContext(ended)
			close(release)
		},
		"a failure beside the cancel": func(ctx context.Context, p *pool.Pool) {
			ctx, cancel := context.WithCancel(ctx)
			p.Go(ctx, func(ctx context.Context) (int, error) {
				cancel()
				return 0, errors.Join(ctx.Err(), check.ErrBoom)
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			p, errs := newPool(t), &lostErrors{}
			drop(errs.context(t, name), p)
			collectUntil(t, func() bool { return len(errs.got()) > 0 })
			want := check.ErrBoom
			if name == "Goexit" {
				want = tick.ErrGoexit
			}
			if got := errs.got()[0]; got.task != "mail" || got.value != name || !errors.Is(got.err, want) {
				t.Fatalf("got %+v", got)
			}
		})
	}

	t.Run("a task that came after Shutdown", func(t *testing.T) {
		errs := &lostErrors{}
		p := pool.New("mail", pool.Policy{Workers: 1})
		check.Shutdown(t, p)
		p.Go(errs.context(t, 1), check.Value(1))
		collectUntil(t, func() bool { return len(errs.got()) > 0 })
		check.Is(t, errs.got()[0].err, pool.ErrClosed)
		check.Is(t, errs.got()[0].err, tick.ErrNotStarted)
	})

	t.Run("what is not lost", func(t *testing.T) {
		p, errs := newPool(t), &lostErrors{}
		ctx := errs.context(t, "no")

		if _, err := p.Go(ctx, boom).Wait(); err != check.ErrBoom {
			t.Fatalf("got %#v", err)
		}
		if _, err := p.Go(ctx, boom).WaitContext(ctx); err != check.ErrBoom {
			t.Fatalf("got %#v", err)
		}
		p.Go(ctx, check.Value(1))
		p.Go(ctx, check.Panicking("p")) // reported already

		ended, cancel := context.WithCancel(ctx)
		started := make(chan struct{})
		p.Go(ended, func(ctx context.Context) (int, error) { close(started); return check.UntilCanceled(ctx) })
		<-started
		cancel()
		p.Go(ended, check.Value(1)) // never starts

		kept := p.Go(ctx, boom)
		for range 3 { // an error that comes after all the others shows that these are done
			p.Go(errs.context(t, "last"), boom)
		}
		collectUntil(t, func() bool { return len(errs.got()) >= 3 })
		for range 10 {
			runtime.GC()
			time.Sleep(time.Millisecond)
		}
		for _, l := range errs.got() {
			if l.value != "last" {
				t.Errorf("got %+v", l)
			}
		}
		_, err := kept.Wait()
		check.Is(t, err, check.ErrBoom)
	})

	t.Run("without a hook it goes to the log", func(t *testing.T) {
		logs := check.CaptureLogs(t)
		p := pool.New("no hook", pool.Policy{Workers: 1, Queue: 1})
		defer check.Shutdown(t, p)
		p.Go(t.Context(), boom)
		collectUntil(t, func() bool { return slices.Contains(logs.Lost(), "no hook") })
	})

	t.Run("a hook that panics, blocks or exits", func(t *testing.T) {
		logs := check.CaptureLogs(t)
		p := pool.New("bad hook", pool.Policy{Workers: 1, Queue: 4})
		defer check.Shutdown(t, p)
		block := make(chan struct{})
		defer close(block)
		for _, bad := range []func(){func() { <-block }, runtime.Goexit, func() { panic("hook") }} {
			hook := &tick.Hook{Lost: func(context.Context, tick.TaskInfo, error) { bad() }}
			p.Go(tick.WithHook(t.Context(), hook), boom)
		}
		errs := &lostErrors{}
		p.Go(errs.context(t, 1), boom)
		// The panic is in the log, and the others still get their reports.
		collectUntil(t, func() bool {
			return len(errs.got()) == 1 && slices.Contains(logs.Lost(), "bad hook") && logs.Count() > 0
		})
	})
}
