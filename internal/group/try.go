package group

import (
	"context"

	"github.com/leonardomso/tick/internal/core"
)

// Try is tick.Try.
func Try[T any](ctx context.Context, name string, f func(context.Context) (T, error)) (val T, err error) {
	core.Exec(ctx, core.HookFrom(ctx), name, core.Single, f, &val, &err)
	return val, err
}
