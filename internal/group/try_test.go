package group_test

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"testing"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

func TestTry(t *testing.T) {
	ended, cancel := context.WithCancel(t.Context())
	cancel()

	got, err := tick.Try(ended, "t", check.Value(3)) // it runs, although the context has ended
	check.Nil(t, err)
	if got != 3 {
		t.Fatalf("got %d", got)
	}

	got, err = tick.Try(t.Context(), "t", func(context.Context) (int, error) { return 4, check.ErrBoom })
	if got != 4 || err != check.ErrBoom {
		t.Fatalf("got %d, %v", got, err)
	}

	_, err = tick.Try(t.Context(), "t", check.Panicking("p"))
	check.PanicError(t, err, "t", "p")

	_, err = tick.Try(t.Context(), "t", check.Failure(&brokenError{"Is"}))
	check.PanicError(t, err, "t", "broken Is")

	_, err = tick.Try[int](t.Context(), "t", nil)
	if err == nil {
		t.Fatal("a nil function must be a panic")
	}
}

func TestTryHook(t *testing.T) {
	type key struct{}
	var seen []string
	hook := &tick.Hook{
		TaskStart: func(ctx context.Context, task tick.TaskInfo) context.Context {
			return context.WithValue(ctx, key{}, "start "+task.Name)
		},
		TaskEnd: func(ctx context.Context, task tick.TaskInfo, err error) {
			seen = append(seen, fmt.Sprint(ctx.Value(key{}), ", end ", task.Name, " ", err))
		},
	}
	ctx := tick.WithHook(t.Context(), hook)
	value := func(ctx context.Context) (any, error) { return ctx.Value(key{}), nil }
	if got, err := tick.Try(ctx, "a", value); got != "start a" || err != nil {
		t.Fatalf("got %v, %v", got, err)
	}
	_, _ = tick.Try(ctx, "b", check.Panicking("p"))
	want := []string{"start a, end a <nil>", `start b, end b tick: task "b" panicked: p`}
	if !slices.Equal(seen, want) {
		t.Fatalf("got %q", seen)
	}
}

func TestTryGoexit(t *testing.T) {
	var reported error
	ctx := tick.WithHook(t.Context(), &tick.Hook{TaskEnd: func(_ context.Context, _ tick.TaskInfo, err error) { reported = err }})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = tick.Try(ctx, "t", func(context.Context) (int, error) { runtime.Goexit(); return 0, nil })
		t.Error("returned")
	}()
	<-done
	check.Is(t, reported, tick.ErrGoexit)
}

func TestTryAllocations(t *testing.T) {
	if n := testing.AllocsPerRun(100, func() { _, _ = tick.Try(t.Context(), "t", one) }); n != 0 {
		t.Fatalf("got %v allocations", n)
	}
}
