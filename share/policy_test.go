package share_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/share"
)

func TestShareValues(t *testing.T) {
	type key struct{}
	with := func(ctx context.Context, v string) context.Context { return context.WithValue(ctx, key{}, v) }
	value := func(ctx context.Context, _ int) (any, error) {
		time.Sleep(time.Second)
		return ctx.Value(key{}), ctx.Err()
	}
	first := share.Policy{Values: share.FirstCaller}
	check.Bubble(t, "none by default", func(t *testing.T) {
		for _, s := range []*share.Share[int, any]{share.New("s", value), share.NewWith("s", value, share.Policy{})} {
			v, err := s.Do(with(t.Context(), "a"), 1)
			check.Nil(t, err)
			if v != nil {
				t.Fatalf("got %v", v)
			}
		}
	})
	check.Bubble(t, "those of the caller that started the call", func(t *testing.T) {
		s := share.NewWith("s", value, first)
		go func() { _, _ = s.Do(with(context.Background(), "a"), 1) }()
		synctest.Wait()
		v, err := s.Do(with(t.Context(), "b"), 1)
		check.Nil(t, err)
		if v != "a" {
			t.Fatalf("got %v", v)
		}
		v, err = s.Do(with(t.Context(), "b"), 1) // a new call
		check.Nil(t, err)
		if v != "b" {
			t.Fatalf("got %v", v)
		}
	})
	check.Bubble(t, "the end of that caller does not end the call", func(t *testing.T) {
		s := share.NewWith("s", func(ctx context.Context, _ int) (any, error) {
			if _, ok := ctx.Deadline(); ok {
				return nil, errors.New("it has a deadline")
			}
			time.Sleep(2 * time.Second)
			return ctx.Value(key{}), ctx.Err()
		}, first)
		ctx, cancel := context.WithTimeout(with(context.Background(), "a"), time.Second)
		defer cancel()
		left := make(chan error)
		go func() { _, err := s.Do(ctx, 1); left <- err }()
		synctest.Wait()
		v, err := s.Do(t.Context(), 1)
		check.Nil(t, err)
		if v != "a" {
			t.Fatalf("got %v", v)
		}
		check.Is(t, <-left, context.DeadlineExceeded)
	})
	check.Bubble(t, "the last caller that leaves still cancels it", func(t *testing.T) {
		s := share.NewWith("s", func(ctx context.Context, _ int) (int, error) { return check.UntilCanceled(ctx) }, first)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		_, err := s.Do(ctx, 1)
		check.Is(t, err, context.DeadlineExceeded)
		check.Elapsed(t, start, time.Second)
	})
	check.Bubble(t, "finds a cycle, also through the values", func(t *testing.T) {
		var s *share.Share[int, int]
		s = share.NewWith("s", func(ctx context.Context, k int) (int, error) { return s.Do(ctx, 1-k) }, first)
		_, err := s.Do(t.Context(), 0)
		check.Is(t, err, share.ErrCycle)
	})
	check.Bubble(t, "has the hook of the first caller", func(t *testing.T) {
		names := make(chan string, 2)
		hook := &tick.Hook{TaskStart: func(ctx context.Context, task tick.TaskInfo) context.Context { names <- task.Name; return ctx }}
		_, err := share.NewWith("s", value, first).Do(tick.WithHook(t.Context(), hook), 1)
		check.Nil(t, err)
		if n := <-names; n != "s" || len(names) != 0 {
			t.Fatalf("got %q and %d more", n, len(names))
		}
	})
	check.Panics(t, func() { share.NewWith("s", value, share.Policy{Values: 9}) })
	check.Panics(t, func() { share.NewWith[int, int]("s", nil, first) })
}

func TestShareLastCallerSeesTheFailure(t *testing.T) {
	errFlush := errors.New("flush failed")
	for name, f := range map[string]func(context.Context, int) (int, error){
		"joined with the cancel": func(ctx context.Context, _ int) (int, error) {
			<-ctx.Done()
			return 0, errors.Join(ctx.Err(), errFlush)
		},
		"that wraps the cancel": func(ctx context.Context, _ int) (int, error) {
			<-ctx.Done()
			return 0, errors.Join(errFlush, ctx.Err())
		},
	} {
		check.Bubble(t, name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			_, err := share.New("s", f).Do(ctx, 1)
			check.Is(t, err, errFlush)
			check.Is(t, err, context.DeadlineExceeded)
		})
	}
	check.Bubble(t, "a plain cancel stays one", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := share.New("s", func(ctx context.Context, _ int) (int, error) { return check.UntilCanceled(ctx) }).Do(ctx, 1)
		check.Is(t, err, context.DeadlineExceeded)
		if got := err.Error(); got != `tick: shared call "s" was canceled: context deadline exceeded` {
			t.Fatalf("got %s", got)
		}
	})
}
