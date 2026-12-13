package core_test

import (
	"context"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/core"
)

func TestWatchStuck(t *testing.T) {
	names := func() []string { return []string{"a", "b", "c"} }

	check.Bubble(t, "reports in order, also if Stuck calls Goexit", func(t *testing.T) {
		var got []string
		hook := &core.Hook{Stuck: func(_ context.Context, task core.TaskInfo) {
			got = append(got, task.Name)
			runtime.Goexit()
		}}
		w := core.WatchStuck(t.Context(), hook, names)
		time.Sleep(time.Minute)
		w.Stop()
		if !slices.Equal(got, names()) {
			t.Fatalf("got %v", got)
		}
	})

	check.Bubble(t, "Stop ends it", func(t *testing.T) {
		stuck := check.NewStuck()
		w := core.WatchStuck(t.Context(), stuck.Hook(), names)
		time.Sleep(10*time.Second - 1)
		w.Stop()
		time.Sleep(time.Minute)
		stuck.Got(t)
		(*core.Watch)(nil).Stop() // as an owner does that never waited
	})
}
