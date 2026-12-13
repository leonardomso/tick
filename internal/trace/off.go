//go:build !ticktrace

package trace

// On reports whether the build records steps. It is a constant, so the compiler
// removes the code that it guards.
const On = false

// Step does nothing in this build.
func Step(any, string, State, ...any) {}

// Name does nothing in this build.
func Name(string, any) string { return "" }

// Order does nothing in this build.
func Order() (done func()) { return func() {} }

// Pause does nothing in this build.
func Pause() {}
