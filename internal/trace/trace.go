// Package trace records the steps of a scheduler, so that a test can compare
// them with its model in models/. A normal build has none of it. Use the build
// tag ticktrace to turn it on.
//
// Guard each call, so that a normal build does not compute the arguments:
//
//	if trace.On {
//		trace.Step(g, "Admit", trace.State{"started": n}, trace.Name("t", task))
//	}
package trace

// State holds the variables of the model that the code knows after a step.
type State map[string]any
