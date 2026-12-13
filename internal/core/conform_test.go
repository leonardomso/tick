//go:build ticktrace

package core_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

// TestLostConforms compares readers of a failed task with models/lost. The garbage
// collector runs at the worst moment: when a reader has the error and has not marked it.
func TestLostConforms(t *testing.T) {
	defer trace.PauseWith(func() {
		for range 3 {
			runtime.GC() // one to find the task, and the next ones to let the cleanup run
			runtime.Gosched()
		}
		time.Sleep(time.Millisecond)
	})()
	for i := range 60 {
		readers := 1 + rand.IntN(3)
		if i%3 == 0 {
			readers = 1 // the worst case, because nobody else keeps the task
		}
		t.Run(fmt.Sprint(i, " with ", readers), func(t *testing.T) {
			reads := make([]bool, readers)
			for i := range reads {
				reads[i] = rand.IntN(4) > 0
			}
			lost := make(chan struct{}, 1)
			hook := &core.Hook{Lost: func(context.Context, core.TaskInfo, error) { lost <- struct{}{} }}
			steps := trace.Record(func() {
				readAll(failedTask(hook), reads)
				for range 10 { // the steps then have the Collect
					runtime.GC()
					time.Sleep(time.Millisecond)
				}
			})
			if i := slices.IndexFunc(steps, func(e trace.Event) bool { return e.Action == "Collect" }); i < 0 {
				t.Fatal("the garbage collector never found the task")
			}
			if read := slices.Contains(reads, true); read == (len(lost) > 0) {
				t.Errorf("the error was read: %v, and reported: %v", read, !read)
			}
			config := "Lost.cfg"
			if readers == 1 {
				config = "LostOne.cfg"
			}
			// Drop is not recorded, because Go does not tell when a goroutine lets a task go.
			check.Conforms(t, "lost", steps, "-hidden", "3", "-config", config, "Lost.tla")
		})
	}
}

// readAll starts a goroutine for each element of reads, which reads the error if the
// element is true. The task is gone after that.
func readAll(task *core.Task[struct{}], reads []bool) {
	if len(reads) == 1 { // without a closure, which would keep the task
		if reads[0] {
			_, _ = task.Wait()
		}
		return
	}
	var wg sync.WaitGroup
	for _, read := range reads {
		wg.Go(func() {
			if read {
				_, _ = task.Wait()
			}
		})
	}
	wg.Wait()
}
