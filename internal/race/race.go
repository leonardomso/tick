// Package race returns the first success of several tasks.
package race

import (
	"context"
	"fmt"
	"sync"

	"github.com/leonardomso/tick/internal/contest"
	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

// Run is tick.Race.
func Run[T any](ctx context.Context, limit int, name string, tasks ...func(context.Context) (T, error)) (T, error) {
	core.CheckLimit(limit)
	if len(tasks) == 0 {
		panic(fmt.Sprintf("tick: Race(%q) needs at least one task", name))
	}
	c := &contest.Contest[T]{}
	c.Open(ctx, name)
	var wg sync.WaitGroup
	// Skip calls methods of the cause of ctx. If one panics, the tasks still end
	// before Run does.
	defer wg.Wait()
	defer c.Cancel()
	slots := make(chan struct{}, min(limit, len(tasks)))
	for i, task := range tasks {
		select {
		case slots <- struct{}{}:
			if trace.On {
				trace.Step(c, "Slot", nil)
			}
		case <-c.Over():
		}
		if !c.Begin() {
			for ; i < len(tasks); i++ {
				c.Skip(i)
			}
			break
		}
		wg.Go(func() {
			defer func() {
				if trace.On {
					trace.Step(c, "Release", nil, i) // before the loop can see it
				}
				<-slots
			}()
			c.Run(i, task)
		})
	}
	wg.Wait()
	return c.Result()
}
