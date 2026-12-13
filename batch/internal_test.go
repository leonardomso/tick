package batch

import (
	"context"
	"runtime"
	"testing"
	"testing/synctest"
	"time"
)

// A batch that has ended must leave the list of the batches that run, because it holds the
// results.
func TestActive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := New("b", func(_ context.Context, items []int) ([]int, error) {
			time.Sleep(time.Duration(items[0]) * time.Second)
			if items[0]%2 == 0 {
				runtime.Goexit()
			}
			return items, nil
		}, Policy{MaxSize: 1, Limit: 8})
		for item := range 6 {
			go func() { _, _ = b.Do(t.Context(), item) }()
			synctest.Wait()
		}
		for second := range 6 { // the batch of item 0 has ended
			b.mu.Lock()
			if got := len(b.active); got != 5-second {
				t.Errorf("got %d batches after %d seconds, want %d", got, second, 5-second)
			}
			for i, c := range b.active {
				if c.place != i {
					t.Errorf("place %d has a batch with place %d", i, c.place)
				}
			}
			b.mu.Unlock()
			time.Sleep(time.Second)
			synctest.Wait()
		}
		if err := b.Shutdown(t.Context()); err != nil {
			t.Error(err)
		}
	})
}
