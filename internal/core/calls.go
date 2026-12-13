package core

import "time"

// Calls knows how long the goroutines that a scheduler calls need to come. The scheduler
// guards it with its lock. The zero value is ready.
//
// A worker that comes soon can do many tiny tasks, so a scheduler then saves the cost of
// more workers. But if all CPUs are busy, a worker can need 20 ms to come. Then each task
// needs its own worker, because the tasks would wait for that one.
type Calls struct {
	at   time.Duration // when the first worker on its way was called. 0 if not measured
	late int           // how many of the next answers of Soon are false
}

const (
	lateAfter = 100 * time.Microsecond // a worker that sleeps comes earlier if a CPU is free
	lateUnit  = time.Microsecond       // each one of the delay is one answer
)

// epoch makes a time that needs 8 bytes instead of 24.
var epoch = time.Now() //nolint:gochecknoglobals // it never changes

// Called says that the first worker is on its way.
func (c *Calls) Called() { c.at = time.Since(epoch) }

// Came says that a worker came. It measures only the first one after Called.
func (c *Calls) Came() {
	if c.at == 0 {
		return
	}
	if d := time.Since(epoch) - c.at; d > lateAfter {
		c.late = int(d / lateUnit)
	}
	c.at = 0
}

// Soon reports whether the worker that is on its way comes soon. After a late one, the
// answer is false for some time, and then Soon tries again. So the late ones cost about
// 1 us for each task at most.
func (c *Calls) Soon() bool {
	if c.late > 0 {
		c.late--
		return false
	}
	return true
}
