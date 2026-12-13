package pool

import (
	"context"
	"testing"
	"time"
)

// A task can come after a sweep has told the only worker to leave, and before this worker
// has left. Then the worker must take the task, because nobody else comes.
func TestTaskBetweenSweepAndLeave(t *testing.T) {
	p := New("p", Policy{Workers: 1, Queue: 1})
	p.tasks.every = time.Microsecond
	pause := 0
	for i := range 20_000 {
		// Wait for a different time after each task, so that some tasks come at that moment.
		for range i % 2000 {
			pause++
		}
		got, err := p.Go(t.Context(), func(context.Context) (int, error) { return i, nil }).Wait()
		if got != i || err != nil {
			t.Errorf("got %d, %v, want %d", got, err, i)
		}
	}
	t.Log(pause, "steps of waiting")
	if err := p.Shutdown(context.Background()); err != nil {
		t.Error(err)
	}
}
