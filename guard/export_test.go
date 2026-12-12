package guard

import "context"

// CopyOf returns the number of the copy of a Hedge that has ctx. It works only
// with the build tag ticktrace.
func CopyOf(ctx context.Context) int {
	i, _ := ctx.Value(copyKey{}).(int)
	return i
}
