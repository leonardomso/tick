// Package race returns the first success of several tasks.
package race

import (
	"context"
	"fmt"

	"github.com/leonardomso/tick/internal/contest"
	"github.com/leonardomso/tick/internal/core"
)

// Run is tick.Race.
func Run[T any](ctx context.Context, limit int, name string, tasks ...func(context.Context) (T, error)) (T, error) {
	core.CheckLimit(limit)
	if len(tasks) == 0 {
		panic(fmt.Sprintf("tick: Race(%q) needs at least one task", name))
	}
	c := contest.Open[T](ctx, name)
	defer c.Close()
	for i, task := range tasks {
		c.Go(i, limit, task)
	}
	return c.Result()
}
