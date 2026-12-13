package stream_test

import (
	"context"
	"iter"
	"slices"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

// streams returns the two functions that take a sequence.
func streams() map[string]func(context.Context, tick.Limit, string, iter.Seq[int], func(context.Context, int) (int, error)) iter.Seq2[int, error] {
	return map[string]func(context.Context, tick.Limit, string, iter.Seq[int], func(context.Context, int) (int, error)) iter.Seq2[int, error]{
		"Stream":          tick.Stream[int, int],
		"StreamUnordered": tick.StreamUnordered[int, int],
	}
}

// minutes is a function that ignores its context for item minutes.
func minutes(_ context.Context, item int) (int, error) {
	time.Sleep(time.Duration(item) * time.Minute)
	return item, nil
}

// read ranges over a stream until its end, or until leave values came. It returns the last
// error.
func read(s iter.Seq2[int, error], leave int) (err error) {
	for _, err = range s {
		if leave--; leave == 0 {
			break
		}
	}
	return err
}

func TestStuck(t *testing.T) {
	for name, stream := range streams() {
		// begin returns a context that ends after a second.
		begin := func(t *testing.T) (*check.Stuck, context.Context) {
			t.Helper()
			stuck := check.NewStuck()
			ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), stuck.Hook()))
			time.AfterFunc(time.Second, cancel)
			return stuck, ctx
		}

		check.Bubble(t, name+": the parent ends while the reader waits", func(t *testing.T) {
			stuck, ctx := begin(t)
			_ = read(stream(ctx, 3, "s", slices.Values([]int{1, 3, 2, 4}), minutes), -1)
			stuck.Got(t, "s at 11s", "s at 11s", "s at 11s") // once, although the reader waits often
		})

		check.Bubble(t, name+": a call of which the neighbours have ended", func(t *testing.T) {
			stuck, ctx := begin(t)
			_ = read(stream(ctx, 5, "s", slices.Values([]int{0, 1, 0, 0, 2}), minutes), -1)
			stuck.Got(t, "s at 11s", "s at 11s")
		})

		check.Bubble(t, name+": the reader left", func(t *testing.T) {
			stuck := check.NewStuck()
			ctx := tick.WithHook(t.Context(), stuck.Hook())
			start := time.Now()
			check.Nil(t, read(stream(ctx, 3, "s", slices.Values([]int{1, 4, 3}), minutes), 1))
			check.Elapsed(t, start, 4*time.Minute)
			stuck.Got(t, "s at 1m10s", "s at 1m10s")
		})

		check.Bubble(t, name+": after a panic", func(t *testing.T) {
			stuck := check.NewStuck()
			ctx := tick.WithHook(t.Context(), stuck.Hook())
			err := read(stream(ctx, 2, "s", slices.Values([]int{2, 1}), func(ctx context.Context, item int) (int, error) {
				_, _ = minutes(ctx, item)
				if item == 1 {
					panic("p")
				}
				return 0, nil
			}), -1)
			check.PanicError(t, err, "s[1]", "p")
			stuck.Got(t, "s at 1m10s")
		})

		check.Bubble(t, name+": a sequence that ignores the cancel", func(t *testing.T) {
			stuck, ctx := begin(t)
			items := func(yield func(int) bool) {
				if yield(0) {
					time.Sleep(time.Hour)
				}
			}
			check.Nil(t, read(stream(ctx, 2, "s", items, minutes), -1)) // no more items, so nothing was cut
			stuck.Got(t, "s at 11s")
		})

		check.Bubble(t, name+": not without a cancel, and not for calls that end", func(t *testing.T) {
			stuck := check.NewStuck()
			check.Nil(t, read(stream(tick.WithHook(t.Context(), stuck.Hook()), 2, "s", slices.Values([]int{1, 2, 3}), minutes), -1))
			stuck.Got(t)

			stuck, ctx := begin(t)
			err := read(stream(ctx, 2, "s", slices.Values([]int{1, 2, 3}), func(ctx context.Context, _ int) (int, error) {
				return check.UntilCanceled(ctx)
			}), -1)
			check.Is(t, err, context.Canceled)
			time.Sleep(time.Hour)
			stuck.Got(t)
		})
	}

	check.Bubble(t, "StreamUnordered: after the failure of another call", func(t *testing.T) {
		stuck := check.NewStuck()
		ctx := tick.WithHook(t.Context(), stuck.Hook())
		err := read(tick.StreamUnordered(ctx, 3, "s", slices.Values([]int{0, 2, 1, 3}), func(ctx context.Context, item int) (int, error) {
			_, _ = minutes(ctx, item)
			if item == 1 {
				return 0, check.ErrBoom
			}
			return 0, nil
		}), -1)
		check.Is(t, err, check.ErrBoom)
		stuck.Got(t, "s at 1m10s", "s at 1m10s")
	})
}

// The report can come while the loop body runs. A call that has ended is then not stuck, also
// if the reader has not taken its result.
func TestStuckWhileTheBodyRuns(t *testing.T) {
	for name, stream := range streams() {
		check.Bubble(t, name, func(t *testing.T) {
			stuck := check.NewStuck()
			ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), stuck.Hook()))
			time.AfterFunc(time.Second, cancel)
			seconds := func(_ context.Context, item int) (int, error) {
				time.Sleep(time.Duration(item) * time.Second)
				return item, nil
			}
			var err error
			for _, e := range stream(ctx, 4, "s", slices.Values([]int{5, 6, 7, 100}), seconds) {
				err = e
				time.Sleep(time.Minute)
			}
			check.Nil(t, err) // no call was cut short
			stuck.Got(t, "s at 11s")
		})
	}
}

func TestStuckTasks(t *testing.T) {
	check.Bubble(t, "a task has the name that Go got", func(t *testing.T) {
		stuck := check.NewStuck()
		ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), stuck.Hook()))
		time.AfterFunc(time.Second, cancel)
		check.Nil(t, read(tick.StreamTasks(ctx, 4, func(_ context.Context, s *tick.Pusher[int]) error {
			s.Go("fast", check.Value(1))
			s.Go("slow", check.After(time.Minute))
			s.Go("fast", check.Value(1))
			s.Go("slower", check.After(time.Hour))
			return nil
		}), -1))
		stuck.Got(t, "slow at 11s", "slower at 11s")
	})

	check.Bubble(t, "the function ignores the end of its context", func(t *testing.T) {
		slow := func(_ context.Context, s *tick.Pusher[int]) error {
			s.Go("good", check.After(time.Second))
			time.Sleep(time.Hour)
			return nil
		}
		stuck := check.NewStuck()
		check.Nil(t, read(tick.StreamTasks(tick.WithHook(t.Context(), stuck.Hook()), 2, slow), 1)) // the reader left
		stuck.Got(t, "StreamTasks at 11s")

		stuck = check.NewStuck()
		ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), stuck.Hook()))
		time.AfterFunc(2*time.Second, cancel)
		check.Nil(t, read(tick.StreamTasks(ctx, 2, slow), -1))
		stuck.Got(t, "StreamTasks at 12s")
	})

	check.Bubble(t, "the function ignores the failure of a task", func(t *testing.T) {
		stuck := check.NewStuck()
		err := read(tick.StreamTasks(tick.WithHook(t.Context(), stuck.Hook()), 2, func(_ context.Context, s *tick.Pusher[int]) error {
			s.Go("bad", check.Failure(check.ErrBoom))
			time.Sleep(time.Minute)
			return nil
		}), -1)
		check.Is(t, err, check.ErrBoom)
		stuck.Got(t, "StreamTasks at 10s")
	})
}
