//go:build ticktrace

package share_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/trace"
	"github.com/leonardomso/tick/share"
)

const (
	modelDos  = 12 // MaxDos of models/share/Runs.conf
	modelAsks = 3  // MaxAsks
)

// pause gives the other goroutines a random time to run.
func pause(r *rand.Rand) {
	switch r.IntN(4) {
	case 0:
	case 1:
		runtime.Gosched()
	default:
		time.Sleep(time.Duration(r.IntN(40)) * time.Microsecond)
	}
}

// shareRun calls Do in a random way, at most modelDos times. Three Shares have one
// key each, so a cycle goes through several.
func shareRun(seed uint64) {
	var (
		mu     sync.Mutex
		source = rand.New(rand.NewPCG(seed, 1))
		left   = modelDos
		shares [3]*share.Share[int, int]
	)
	random := func() *rand.Rand {
		mu.Lock()
		defer mu.Unlock()
		return rand.New(rand.NewPCG(source.Uint64(), 2))
	}
	// do calls Do, and cancels its context at a random time.
	do := func(ctx context.Context, r *rand.Rand) {
		mu.Lock()
		left--
		ok := left >= 0
		mu.Unlock()
		if !ok {
			return
		}
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		if r.IntN(2) == 0 {
			wait := time.Duration(r.IntN(60)) * time.Microsecond
			stop := time.AfterFunc(wait, cancel)
			defer stop.Stop()
		}
		_, _ = shares[r.IntN(3)].Do(ctx, 1)
	}
	f := func(ctx context.Context, _ int) (int, error) {
		r := random()
		pause(r)
		var asks sync.WaitGroup
		for range r.IntN(modelAsks + 1) {
			inner := random()
			if r.IntN(2) == 0 {
				do(ctx, inner)
			} else {
				asks.Go(func() { do(ctx, inner) })
			}
		}
		asks.Wait()
		pause(r)
		if ctx.Err() != nil && r.IntN(4) > 0 {
			return 0, ctx.Err()
		}
		switch r.IntN(4) {
		case 0:
			panic("p")
		case 1:
			runtime.Goexit()
		case 2:
			return 0, check.ErrBoom
		}
		return 1, nil
	}
	for i := range shares {
		shares[i] = share.New(fmt.Sprint("s", i), f)
	}
	var callers sync.WaitGroup
	for range modelDos / 2 {
		r := random()
		callers.Go(func() { pause(r); do(context.Background(), r) })
	}
	callers.Wait()
}

func TestShareConforms(t *testing.T) {
	check.CaptureLogs(t)
	seen := map[string]int{}
	for range 80 {
		seed := rand.Uint64()
		t.Logf("seed %d", seed)
		steps := trace.Record(func() { shareRun(seed) })
		for _, s := range steps {
			seen[s.Action]++
		}
		check.Conforms(t, "share", steps, "-config", "Runs.conf", "Share.tla")
	}
	t.Log(seen)
	// A run in which nothing happens would prove nothing.
	for _, action := range []string{"JoinNew", "JoinOld", "Cycle", "Take", "Leave", "Cancel", "Return", "Finish", "Forget", "Close"} {
		if seen[action] == 0 {
			t.Errorf("no run has the step %s", action)
		}
	}
}
