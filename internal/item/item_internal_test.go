package item

import (
	"context"
	"math"
	"testing"
)

// Each worker takes a number after that of the last item. On a computer with 32 bits,
// such a number does not fit in an int.
func TestNumbersAfterTheLastIndex(t *testing.T) {
	const last = math.MaxInt32 - 1
	for name, first := range map[string]int64{"the first try of a worker": last + 3, "a later try": last} {
		t.Run(name, func(t *testing.T) {
			w := &work[struct{}, struct{}]{name: "t", size: last + 1}
			w.index = func(_ context.Context, i int) error {
				if i != last || w.next.Load() > last+1 {
					t.Errorf("called for the index %d", i)
					return context.Canceled // ends the test
				}
				w.next.Add(2) // as two other workers do
				return nil
			}
			w.next.Store(first)
			if err := w.do(t.Context(), 1); err != nil {
				t.Fatal(err)
			}
		})
	}
}
