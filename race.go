package tick

import (
	"context"
	"fmt"
	"sync"

	"github.com/leonardomso/tick/internal/contest"
	"github.com/leonardomso/tick/internal/core"
)

// Race starts the tasks in order, at most limit at a time, and returns the
// first success. That success cancels the other tasks. Race returns only after
// they have all ended. A task that still waits for a free slot then never
// starts.
//
// If every task fails, Race returns all the errors in the order of tasks,
// joined with [errors.Join]. If ctx ends first, the result matches ctx.Err()
// and [context.Cause]. It matches [ErrNotStarted] only if none of the tasks
// ran.
//
// A panic before a success cancels the other tasks at once, and Race returns
// it. A panic after a success can come from a task that was still running. It
// goes to the Panicked function of the [Hook], because it is not certain that
// somebody reads it. In panics the tasks have the names name[0], name[1] and so
// on. The [Hook] sees name.
//
// Race panics if limit is below 1 or if there are no tasks.
func Race[T any](ctx context.Context, limit Limit, name string, tasks ...func(context.Context) (T, error)) (T, error) {
	core.CheckLimit(int(limit))
	if len(tasks) == 0 {
		panic(fmt.Sprintf("tick: Race(%q) needs at least one task", name))
	}
	c := &contest.Contest[T]{}
	c.Open(ctx, name)
	defer c.Cancel()
	var wg sync.WaitGroup
	slots := make(chan struct{}, min(int(limit), len(tasks)))
	for i, task := range tasks {
		select {
		case slots <- struct{}{}:
		case <-c.Over():
		}
		if !c.Begin() {
			for ; i < len(tasks); i++ {
				c.Skip(i)
			}
			break
		}
		wg.Go(func() {
			defer func() { <-slots }()
			c.Run(i, task)
		})
	}
	wg.Wait()
	return c.Result()
}
