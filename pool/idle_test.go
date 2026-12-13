package pool_test

import (
	"bytes"
	"context"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/pool"
)

// goroutines fails the test unless the pools have want goroutines. It reads the stacks,
// because runtime.NumGoroutine also counts what earlier tests left behind.
func goroutines(t *testing.T, want int) {
	t.Helper()
	synctest.Wait()
	stacks := make([]byte, 1<<20)
	stacks = stacks[:runtime.Stack(stacks, true)]
	if got := bytes.Count(stacks, []byte("created by github.com/leonardomso/tick/pool.(")); got != want {
		t.Fatalf("%d goroutines, want %d", got, want)
	}
}

func TestIdleWorkers(t *testing.T) {
	const idle = time.Second // the time between two sweeps
	// burst runs n tasks at the same time, each for a millisecond.
	burst := func(t *testing.T, p *pool.Pool, n int) {
		t.Helper()
		var all sync.WaitGroup
		for range n {
			all.Go(func() { _, _ = p.Go(t.Context(), check.After(time.Millisecond)).Wait() })
		}
		all.Wait()
	}

	check.Bubble(t, "a new pool has no goroutine", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 8, Queue: 1})
		goroutines(t, 0)
		check.Shutdown(t, p)
		goroutines(t, 0)
	})
	check.Bubble(t, "a pool starts only the workers that it needs", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 8, Queue: 8})
		burst(t, p, 3)
		goroutines(t, 3)
		check.Shutdown(t, p)
		goroutines(t, 0)
	})
	// Nobody calls Shutdown. If a goroutine stays, the bubble does not end either.
	check.Bubble(t, "a forgotten pool ends its goroutines", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 8, Queue: 8})
		burst(t, p, 8)
		goroutines(t, 8)
		time.Sleep(2 * idle)
		goroutines(t, 0)
	})
	check.Bubble(t, "the pool works again after a rest", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 2, Queue: 8})
		defer check.Shutdown(t, p)
		for range 3 {
			start := time.Now()
			burst(t, p, 4)
			check.Elapsed(t, start, 2*time.Millisecond) // so both workers ran
			goroutines(t, 2)
			time.Sleep(3 * idle)
			goroutines(t, 0)
		}
	})
	check.Bubble(t, "a worker that the pool needs stays", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 8, Queue: 8})
		defer check.Shutdown(t, p)
		burst(t, p, 8)
		for range 50 { // one task at a time, more often than the sweeps
			burst(t, p, 1)
			time.Sleep(idle / 10)
		}
		goroutines(t, 1)
	})
	check.Bubble(t, "a task that runs is not idle", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 2, Queue: 8})
		defer check.Shutdown(t, p)
		long := p.Go(t.Context(), check.After(time.Hour))
		burst(t, p, 1)
		time.Sleep(3 * idle)
		if _, err := long.Wait(); err != nil {
			t.Fatal(err)
		}
	})
}

// Tasks come at the moment of each sweep, from several callers.
func TestSweepAndGo(t *testing.T) {
	check.Bubble(t, "no task is lost", func(t *testing.T) {
		p := pool.New("p", pool.Policy{Workers: 4, Queue: 2})
		defer check.Shutdown(t, p)
		var callers sync.WaitGroup
		for caller := range 4 {
			callers.Go(func() {
				for round := range 200 {
					got, err := p.Go(t.Context(), check.Value(round)).Wait()
					if got != round || err != nil {
						t.Errorf("caller %d, round %d: got %d, %v", caller, round, got, err)
					}
					time.Sleep(time.Second)
				}
			})
		}
		callers.Wait()
	})
	check.Bubble(t, "Shutdown at the moment of a sweep", func(t *testing.T) {
		for range 200 {
			p := pool.New("p", pool.Policy{Workers: 4, Queue: 2})
			for range 4 {
				p.Go(t.Context(), check.Value(1))
			}
			time.Sleep(time.Second)
			check.Shutdown(t, p)
			check.Nil(t, p.Shutdown(context.Background()))
		}
	})
}
