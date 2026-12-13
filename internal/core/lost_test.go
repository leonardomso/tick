package core_test

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/core"
)

// failedTask returns a task that has failed, and whose error is reported if nobody reads
// it.
func failedTask(hook *core.Hook) *core.Task[struct{}] {
	t := &core.Task[struct{}]{}
	core.Fail(t, check.ErrBoom)
	core.WatchError(context.Background(), hook, "t", t)
	core.Finish(t)
	return t
}

// TestErrorThatIsReadIsNeverLost lets the garbage collector run all the time. A task that
// its reader does not need any more can then go at any moment, also inside Wait.
func TestErrorThatIsReadIsNeverLost(t *testing.T) {
	var lost atomic.Int64
	hook := &core.Hook{Lost: func(context.Context, core.TaskInfo, error) { lost.Add(1) }}
	stop := make(chan struct{})
	var collector sync.WaitGroup
	collector.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				runtime.GC()
			}
		}
	})
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for i := range 20_000 {
				var err error
				if i%2 == 0 {
					_, err = failedTask(hook).Wait()
				} else {
					_, err = failedTask(hook).WaitContext(context.Background())
				}
				if err != check.ErrBoom {
					t.Errorf("got %v", err)
				}
			}
		})
	}
	readers.Wait()
	close(stop)
	collector.Wait()
	for range 5 {
		runtime.GC() //nolint:revive // this is the test
	}
	if n := lost.Load(); n != 0 {
		t.Fatalf("%d errors were reported as lost, but each one was read", n)
	}
}
