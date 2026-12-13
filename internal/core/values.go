package core

import "context"

// ValuesContext is canceled like Context, and has the values of Values. It is for work of
// a Drain that has the values of one caller, but not its end.
type ValuesContext struct {
	context.Context // Drain.Ctx

	Values context.Context
}

// Value asks Drain.Ctx first. It has no values of a user, but context.Cause finds
// the canceled context through a value. A caller can pass a type that hides the
// end of a request, and this value of the request must not win.
func (c *ValuesContext) Value(key any) any {
	if v := c.Context.Value(key); v != nil {
		return v
	}
	return c.Values.Value(key)
}
