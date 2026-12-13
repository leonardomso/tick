package batch_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"runtime"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/batch"
	"github.com/leonardomso/tick/internal/check"
)

// FuzzBatcher runs a random program on a batcher and on a simple reference, and
// compares the two after each operation. Each pair of bytes is an operation and
// its argument. The first two pairs have the settings of the batcher.
func FuzzBatcher(f *testing.F) {
	f.Add([]byte{1, 1, 0, 0, 0, 0, 0, 0, 2, 0})
	f.Add([]byte{2, 3, 1, 0, 0, 8, 0, 0, 3, 0, 4, 3, 2, 0, 5, 0})
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 1, 5, 0, 6, 0, 2, 0})
	for seed := range uint64(20) {
		r := rand.New(rand.NewPCG(seed, 0))
		program := make([]byte, 80)
		for i := range program {
			program[i] = byte(r.IntN(256))
		}
		f.Add(program)
	}
	f.Fuzz(func(t *testing.T, program []byte) {
		if len(program) < 4 || len(program) > 400 {
			return
		}
		synctest.Test(t, func(t *testing.T) { runBatchProgram(t, program) })
	})
}

var errEnded = errors.New("the caller ended the context")

// batchModel is the reference: a batcher without goroutines.
type batchModel struct {
	size, limit int
	wait        time.Duration

	callers  []*modelCaller
	current  *modelBatch
	ready    []*modelBatch
	running  []*modelBatch
	closed   bool
	canceled bool
	cut      bool
}

type modelCaller struct {
	ctx context.Context
	end context.CancelCauseFunc // nil if the context cannot end

	// The answer of the batcher and the one of the reference.
	got, want int
	err       error
	errs      []error // what err matches; none for a success
	back      bool
	done      bool
}

type modelBatch struct {
	items  []int // numbers of callers
	opened time.Time
}

// realBatch is a call of the function.
type realBatch struct {
	items   []int
	release chan byte
}

func (m *batchModel) answer(b *modelBatch, errs ...error) {
	for _, i := range b.items {
		if c := m.callers[i]; !c.done {
			c.done, c.want, c.errs = true, 2*i, errs
		}
	}
}

// settle starts the batches that can start now.
func (m *batchModel) settle() {
	leave := func(b *modelBatch, reason ...error) {
		if b == nil {
			return
		}
		b.items = slices.DeleteFunc(b.items, func(i int) bool {
			c := m.callers[i]
			if c.ctx.Err() == nil {
				return false
			}
			c.done, c.errs = true, append(slices.Clone(reason), errEnded)
			return true
		})
	}
	leave(m.current, tick.ErrNotStarted)
	for _, b := range m.ready {
		leave(b, tick.ErrNotStarted)
	}
	for _, b := range m.running {
		for _, i := range b.items { // the item stays in the batch
			if c := m.callers[i]; !c.done && c.ctx.Err() != nil {
				c.done, c.errs = true, []error{errEnded}
			}
		}
	}
	for len(m.running) < m.limit {
		var b *modelBatch
		switch {
		case len(m.ready) > 0:
			b, m.ready = m.ready[0], m.ready[1:]
		case m.current != nil && time.Since(m.current.opened) >= m.wait:
			b, m.current = m.current, nil
		default:
			return
		}
		switch {
		case len(b.items) == 0:
		case m.canceled:
			m.answer(b, tick.ErrNotStarted, batch.ErrClosed)
			m.cut = true
		default:
			m.running = append(m.running, b)
		}
	}
}

type shutdownCall struct {
	cancel context.CancelFunc
	err    error
	done   bool
}

func runBatchProgram(t *testing.T, program []byte) {
	m := &batchModel{size: 1 + int(program[0]%4), limit: 1 + int(program[1]%3), wait: time.Duration(program[2]%4) * time.Second}
	// added counts all items of the current batch, also those whose callers left.
	added := 0
	var open []*realBatch // the calls of the function that have not returned
	started := make(chan *realBatch, 400)
	var r check.Reports
	b := batch.New("b", func(_ context.Context, items []int) ([]int, error) {
		call := &realBatch{items: slices.Clone(items), release: make(chan byte)}
		started <- call
		switch <-call.release % 6 {
		case 2:
			return nil, check.ErrBoom
		case 3:
			panic("p")
		case 4:
			runtime.Goexit()
		case 5:
			return make([]int, len(items)+1), nil
		}
		out := items // the function can use its slice again
		for i := range out {
			out[i] *= 2
		}
		return out, nil
	}, batch.Policy{MaxSize: m.size, MaxWait: m.wait, Limit: tick.Limit(m.limit)})
	base := tick.WithHook(context.Background(), r.Hook())
	var calls []*shutdownCall
	panics := 0

	end := func(which int, how byte) { // a call of the function returns
		call := open[which%len(open)]
		open = slices.DeleteFunc(open, func(c *realBatch) bool { return c == call })
		at := slices.IndexFunc(m.running, func(b *modelBatch) bool { return slices.Equal(b.items, call.items) })
		b := m.running[at]
		m.running = slices.Delete(m.running, at, at+1)
		call.release <- how
		switch how % 6 {
		case 2:
			m.answer(b, check.ErrBoom)
		case 3:
			m.answer(b, &tick.PanicError{})
			panics++
		case 4:
			m.answer(b, tick.ErrGoexit)
		case 5:
			m.answer(b, errAny)
		default:
			m.answer(b)
			return
		}
		m.cut = m.cut || m.canceled
	}
	sync := func() {
		t.Helper()
		synctest.Wait()
		m.settle()
		for len(started) > 0 {
			open = append(open, <-started)
		}
		compareBatches(t, m, open, calls)
	}

	for i := 4; i+1 < len(program); i += 2 {
		op, arg := program[i]%8, program[i+1]
		switch op {
		case 0, 1, 7: // Do
			c := &modelCaller{ctx: base}
			if arg&8 != 0 {
				c.ctx, c.end = context.WithCancelCause(base)
			}
			if arg&32 != 0 && c.end != nil {
				c.end(errEnded)
			}
			n := len(m.callers)
			m.callers = append(m.callers, c)
			go func() { c.got, c.err = b.Do(c.ctx, n); c.back = true }()
			switch {
			case c.ctx.Err() != nil:
				c.done, c.errs = true, []error{tick.ErrNotStarted, errEnded}
			case m.closed:
				c.done, c.errs = true, []error{tick.ErrNotStarted, batch.ErrClosed}
			default:
				if m.current == nil {
					m.current, added = &modelBatch{opened: time.Now()}, 0
				}
				m.current.items = append(m.current.items, n)
				if added++; added == m.size {
					m.ready = append(m.ready, m.current)
					m.current = nil
				}
			}
		case 2: // the function returns
			if len(open) > 0 {
				end(int(arg>>3), arg&7)
			}
		case 3: // the context of a caller ends
			if n := len(m.callers); n > 0 {
				if c := m.callers[int(arg)%n]; c.end != nil {
					c.end(errEnded)
				}
			}
		case 4: // time passes
			for range arg % 4 {
				time.Sleep(time.Second)
				sync()
			}
		case 5: // Shutdown
			ctx, cancel := context.WithCancel(context.Background())
			call := &shutdownCall{cancel: cancel}
			calls = append(calls, call)
			go func() { call.err = b.Shutdown(ctx); call.done = true }()
			m.close()
		case 6: // the context of a Shutdown ends
			if n := len(calls); n > 0 {
				call := calls[int(arg)%n]
				m.canceled = m.canceled || !call.done
				call.cancel()
			}
		}
		sync()
	}

	// End everything, and compare once more.
	go func() { _ = b.Shutdown(context.Background()) }()
	m.close()
	sync()
	for len(open) > 0 {
		end(0, 0)
		sync()
	}
	for i, c := range m.callers {
		if !c.back {
			t.Fatalf("Do %d has not returned", i)
		}
	}
	if r.Count() != panics {
		t.Fatalf("%d reports of %d panics", r.Count(), panics)
	}
	for i, c := range calls {
		c.cancel()
		if !c.done || (c.err != nil) != m.cut {
			t.Fatalf("Shutdown %d: done %v, %v. Cut: %v", i, c.done, c.err, m.cut)
		}
	}
}

// errAny stands for an error that a caller cannot match.
var errAny = errors.New("any error")

func (m *batchModel) close() {
	m.closed = true
	if m.current != nil {
		m.ready = append(m.ready, m.current)
		m.current = nil
	}
}

func compareBatches(t *testing.T, m *batchModel, open []*realBatch, calls []*shutdownCall) {
	t.Helper()
	if len(open) != len(m.running) {
		t.Fatalf("%d calls of the function run, want %d", len(open), len(m.running))
	}
	for _, b := range m.running {
		if !slices.ContainsFunc(open, func(r *realBatch) bool { return slices.Equal(r.items, b.items) }) {
			t.Fatalf("no call of the function has the items %v", b.items)
		}
	}
	for i, c := range m.callers {
		if c.back != c.done {
			t.Fatalf("Do %d: returned %v, want %v", i, c.back, c.done)
		}
		if !c.done {
			continue
		}
		if (c.err == nil) != (len(c.errs) == 0) || (c.err == nil && c.got != c.want) {
			t.Fatalf("Do %d: got %d, %v, want %d, %v", i, c.got, c.err, c.want, c.errs)
		}
		for _, e := range c.errs {
			if _, ok := errors.AsType[*tick.PanicError](e); ok {
				check.PanicError(t, c.err, "b", "p")
			} else if e != errAny {
				check.Is(t, c.err, e)
			}
		}
		if len(c.errs) > 0 && c.errs[0] != tick.ErrNotStarted {
			check.NotIs(t, c.err, tick.ErrNotStarted)
		}
	}
	idle := m.closed && len(m.running)+len(m.ready) == 0
	for i, c := range calls {
		if c.done != idle {
			t.Fatalf("Shutdown %d: returned %v, want %v", i, c.done, idle)
		}
	}
}
