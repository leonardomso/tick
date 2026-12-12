//go:build ticktrace

package core_test

import (
	"sync"
	"testing"

	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/core"
	"github.com/leonardomso/tick/internal/trace"
)

func TestGateConforms(t *testing.T) {
	for range 20 {
		steps := trace.Record(func() {
			var g core.Gate
			g.Open()
			var users sync.WaitGroup
			for range 3 {
				users.Go(func() {
					if g.Enter() {
						g.Leave()
					}
				})
			}
			g.Leave()
			users.Wait()
		})
		check.Conforms(t, "gate", steps, "-hidden", "0", "Gate.tla")
	}
}
