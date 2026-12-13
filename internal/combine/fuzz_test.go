package combine_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

// tree makes random work out of nested calls of tick.
type tree struct {
	data  []byte
	nodes int

	mu     sync.Mutex
	raised []string // the marks of all panics
}

func (b *tree) below(n int) int {
	if len(b.data) == 0 {
		return 0
	}
	v := int(b.data[0])
	b.data = b.data[1:]
	return v % n
}

type work = func(context.Context) (int, error)

func (b *tree) raise(kind string, i int) {
	m := fmt.Sprintf("[%s%d]", kind, i)
	b.mu.Lock()
	b.raised = append(b.raised, m)
	b.mu.Unlock()
	panic(m)
}

// leaf is a function that calls nothing of tick.
func (b *tree) leaf() work {
	i, pause := b.nodes, time.Duration(b.below(4))*time.Second
	switch b.below(7) {
	case 1:
		return func(context.Context) (int, error) { time.Sleep(pause); return 0, check.ErrBoom }
	case 2:
		return func(context.Context) (int, error) { time.Sleep(pause); b.raise("p", i); return 0, nil }
	case 3:
		return func(context.Context) (int, error) { time.Sleep(pause); runtime.Goexit(); return 0, nil }
	case 4:
		return check.UntilCanceled
	case 5:
		return func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, context.Cause(ctx) }
	case 6: // a panic after a cancel
		return func(ctx context.Context) (int, error) {
			<-ctx.Done()
			time.Sleep(pause)
			b.raise("late", i)
			return 0, nil
		}
	}
	return func(context.Context) (int, error) { time.Sleep(pause); return i, nil }
}

func (b *tree) node(depth int) work {
	b.nodes++
	if depth == 0 || b.nodes > 30 {
		return b.leaf()
	}
	kind := b.below(8)
	if kind == 0 {
		return b.leaf()
	}
	limit := tick.Limit(1 + b.below(3))
	children := make([]work, 1+b.below(3))
	for i := range children {
		children[i] = b.node(depth - 1)
	}
	call := func(ctx context.Context, f work) (int, error) { return f(ctx) }
	switch kind {
	case 1, 2, 3:
		run := tick.Run[int]
		if kind == 2 {
			run = tick.RunAll[int]
		}
		waits, cleanup := b.below(2) == 1, b.below(4)
		return func(ctx context.Context) (int, error) {
			return run(ctx, limit, func(_ context.Context, g *tick.Group) (int, error) { return b.body(g, children, waits, cleanup) })
		}
	case 4:
		return func(ctx context.Context) (int, error) {
			got, err := tick.Map(ctx, limit, "map", children, call)
			return len(got), err
		}
	case 5:
		leave := b.below(3)
		return func(ctx context.Context) (n int, err error) {
			for _, err = range tick.Stream(ctx, limit, "stream", slices.Values(children), call) {
				if n++; n == leave {
					break
				}
			}
			return n, err
		}
	case 6:
		return func(ctx context.Context) (int, error) { return tick.Race(ctx, limit, "race", children...) }
	}
	budget := b.below(3)
	return func(ctx context.Context) (int, error) {
		return tick.Run(ctx, limit, func(_ context.Context, g *tick.Group) (int, error) {
			n := 0
			tick.Every(g, "every", time.Second, tick.RestartPolicy{MaxPanics: budget}, func(ctx context.Context) error {
				if n++; n > len(children) {
					return tick.ErrStop
				}
				_, err := children[n-1](ctx)
				return err
			})
			return 0, nil
		})
	}
}

func (b *tree) body(g *tick.Group, children []work, waits bool, cleanup int) (int, error) {
	i := b.nodes + 100*cleanup
	switch cleanup {
	case 1:
		g.Cleanup("cleanup", func(context.Context) error { b.raise("c", i); return nil })
	case 2:
		g.Cleanup("cleanup", func(context.Context) error { runtime.Goexit(); return nil })
	case 3:
		g.Cleanup("cleanup", func(context.Context) error { return errors.New("cleanup") })
	}
	tasks := make([]*tick.Task[int], len(children))
	for i, f := range children {
		tasks[i] = g.Go("task", f)
	}
	var errs []error
	for _, task := range tasks {
		if waits {
			_, err := task.Wait()
			errs = append(errs, err)
		}
	}
	return 0, errors.Join(errs...)
}

// FuzzNested nests calls of tick in each other, with failures and a cancel. All of
// it must end, and each panic must reach the caller or the hook.
func FuzzNested(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte("\x01\x01\x02\x04\x01\x02\x00\x02\x05\x02\x01\x03\x06\x01\x02\x03\x04"))
	f.Fuzz(func(t *testing.T, data []byte) {
		synctest.Test(t, func(t *testing.T) {
			b := &tree{data: data}
			deadline := time.Duration(b.below(8)) * time.Second
			if deadline == 0 {
				deadline = time.Hour // only for work that waits for a cancel
			}
			root := b.node(4)
			var r check.Reports
			ctx, cancel := context.WithTimeout(tick.WithHook(t.Context(), r.Hook()), deadline)
			defer cancel()
			start := time.Now()
			// The task turns a Goexit of root into an error.
			_, err := tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (int, error) { return g.Go("root", root).Wait() })
			if took := time.Since(start); took > deadline+time.Minute {
				t.Errorf("took %v after the end of the context", took-deadline)
			}
			panics := r.Panics()
			texts := append(make([]string, 0, 1+len(panics)), fmt.Sprint(err))
			for _, p := range panics {
				texts = append(texts, p.Error())
			}
			seen := strings.Join(texts, "\n")
			for _, m := range b.raised {
				if !strings.Contains(seen, m) {
					t.Errorf("the panic %s is lost in %q", m, seen)
				}
			}
		})
	})
}
