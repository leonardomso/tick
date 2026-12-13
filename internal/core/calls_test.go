package core_test

import (
	"testing"
	"time"

	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/core"
)

func TestCalls(t *testing.T) {
	come := func(c *core.Calls, after time.Duration) {
		c.Called()
		time.Sleep(after)
		c.Came()
	}
	notSoon := func(c *core.Calls) (n int) {
		for !c.Soon() {
			n++
		}
		return n
	}
	check.Bubble(t, "expects a worker soon until one is late", func(t *testing.T) {
		var c core.Calls
		c.Came() // nobody measured this one
		come(&c, 100*time.Microsecond)
		if n := notSoon(&c); n != 0 {
			t.Fatalf("%d answers were false after a fast worker, want 0", n)
		}
	})
	check.Bubble(t, "expects it late for one answer for each microsecond", func(t *testing.T) {
		var c core.Calls
		come(&c, time.Millisecond)
		c.Came()
		come(&c, time.Microsecond) // a fast one does not end it
		if n := notSoon(&c); n != 1000 {
			t.Fatalf("%d answers were false after a delay of 1 ms, want 1000", n)
		}
	})
	check.Bubble(t, "measures only the first worker after a call", func(t *testing.T) {
		var c core.Calls
		come(&c, 0)
		time.Sleep(time.Second)
		c.Came()
		if n := notSoon(&c); n != 0 {
			t.Fatalf("%d answers were false, want 0", n)
		}
	})
}
