package pool_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"runtime"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/pool"
)

// FuzzPool runs a random program on a pool and on a simple reference, and
// compares the two after each operation. Each pair of bytes is an operation and
// its argument. The first pair has the settings of the pool.
func FuzzPool(f *testing.F) {
	f.Add([]byte{0, 0, 0, 0, 2, 0, 5, 0})
	f.Add([]byte{1, 1, 0, 1, 0, 2, 0, 3, 0, 4, 5, 1, 6, 0, 2, 0})
	f.Add([]byte{0, 0, 0, 0, 0, 8, 1, 0, 3, 0, 3, 1, 5, 0, 5, 1, 6, 1})
	f.Add([]byte{1, 1, 0, 64, 0, 64, 0, 64, 0, 0, 0, 128, 1, 0, 2, 0, 2, 0, 2, 0, 5, 0}) // two keys
	for seed := range uint64(20) {
		r := rand.New(rand.NewPCG(seed, 0))
		program := make([]byte, 80)
		for i := range program {
			program[i] = byte(r.IntN(256))
		}
		f.Add(program)
	}
	f.Fuzz(func(t *testing.T, program []byte) {
		if len(program) < 2 || len(program) > 400 {
			return
		}
		synctest.Test(t, func(t *testing.T) { runPoolProgram(t, program) })
	})
}

// poolModel is the reference: a pool without goroutines.
type poolModel struct {
	workers, queue int

	tasks     []*modelTask
	ready     []*modelTask
	behind    []*modelTask // those that wait for an earlier task of their key
	waiting   []*modelTask // callers of Go that wait for room
	running   []*modelTask
	closed    bool
	canceled  bool
	cut       bool
	completed int64
	failed    int64
	accepted  int64
	dropped   int64
	refused   int64
}

type modelTask struct {
	how    byte // 0 and 1: no error, 2: an error, 3: a panic, 4: Goexit
	polite bool // the function ends when its context ends
	key    byte // 0 for none
	ctx    context.Context
	end    context.CancelCauseFunc // nil if the context cannot end

	release chan struct{}
	runs    int // written by the function
	real    *tick.Task[int]

	done bool
	errs []error // what the error matches; none for a success
	ran  bool
}

func (m *poolModel) finish(t *modelTask, errs ...error) {
	m.running = slices.DeleteFunc(m.running, func(r *modelTask) bool { return r == t })
	t.done, t.errs = true, errs
	m.release(t.key)
	if len(errs) == 0 {
		m.completed++
		return
	}
	m.failed++
	m.cut = m.cut || m.canceled
}

// refuse ends a task that the pool did not accept.
func (m *poolModel) refuse(t *modelTask, reason error) {
	m.refused++
	t.done, t.errs = true, []error{tick.ErrNotStarted, reason}
}

// drop ends a task that the pool had accepted.
func (m *poolModel) drop(t *modelTask, reason error) {
	m.dropped++
	t.done, t.errs = true, []error{tick.ErrNotStarted, reason}
}

// dropCanceled takes the tasks out of the queue whose context has ended. It does not need
// a free worker.
func (m *poolModel) dropCanceled() {
	m.behind = slices.DeleteFunc(m.behind, func(t *modelTask) bool {
		if t.ctx.Err() != nil {
			m.drop(t, context.Cause(t.ctx))
		}
		return t.done
	})
	for _, t := range slices.Clone(m.ready) {
		if t.ctx.Err() != nil {
			m.drop(t, context.Cause(t.ctx))
			m.ready = slices.DeleteFunc(m.ready, func(r *modelTask) bool { return r == t })
			m.release(t.key)
		}
	}
}

// release makes the next task of key ready.
func (m *poolModel) release(key byte) {
	i := slices.IndexFunc(m.behind, func(t *modelTask) bool { return key != 0 && t.key == key })
	if i >= 0 {
		m.ready = append(m.ready, m.behind[i])
		m.behind = slices.Delete(m.behind, i, i+1)
	}
}

func (m *poolModel) busy(t *modelTask) bool {
	same := func(o *modelTask) bool { return t.key != 0 && t.key == o.key }
	return slices.ContainsFunc(m.ready, same) || slices.ContainsFunc(m.running, same)
}

// queued is the number of tasks that no free worker can take.
func (m *poolModel) queued() int {
	return len(m.behind) + max(0, len(m.ready)+len(m.running)-m.workers)
}

func (m *poolModel) fits(t *modelTask) bool {
	free := len(m.ready)+len(m.running) < m.workers
	return m.queued() < m.queue || free && !m.busy(t)
}

func (m *poolModel) accept(t *modelTask) {
	m.accepted++
	if m.busy(t) {
		m.behind = append(m.behind, t)
	} else {
		m.ready = append(m.ready, t)
	}
}

// settle gives tasks to the free workers, as long as something changes.
func (m *poolModel) settle() {
	for {
		m.dropCanceled()
		if m.closed {
			for _, t := range m.waiting {
				m.refuse(t, pool.ErrClosed)
			}
			m.waiting = nil
		}
		m.waiting = slices.DeleteFunc(m.waiting, func(t *modelTask) bool {
			if t.ctx.Err() != nil {
				m.refuse(t, context.Cause(t.ctx))
			}
			return t.done
		})
		for _, t := range slices.Clone(m.running) {
			switch {
			case t.polite && t.ctx.Err() != nil:
				m.finish(t, context.Cause(t.ctx))
			case t.polite && m.canceled:
				m.finish(t, pool.ErrClosed)
			}
		}
		if i := slices.IndexFunc(m.waiting, m.fits); i >= 0 { // the first caller for whom there is room
			m.accept(m.waiting[i])
			m.waiting = slices.Delete(m.waiting, i, i+1)
			continue
		}
		if len(m.running) == m.workers || len(m.ready) == 0 {
			return
		}
		t := m.ready[0]
		m.ready = m.ready[1:]
		switch {
		case m.canceled:
			m.drop(t, pool.ErrClosed)
			m.release(t.key)
			m.cut = true
		default:
			t.ran = true
			m.running = append(m.running, t)
		}
	}
}

var errEnded = errors.New("the caller ended the context")

// shutdownCall is a call of Shutdown, or of Drain.
type shutdownCall struct {
	cancel context.CancelFunc
	drains bool
	left   bool // a Drain whose context ended first
	err    error
	done   bool
}

func runPoolProgram(t *testing.T, program []byte) {
	m := &poolModel{workers: 1 + int(program[0]%3), queue: int(program[1] % 4)}
	p := pool.New("p", pool.Policy{Workers: m.workers, Queue: m.queue})
	var r check.Reports
	base := tick.WithHook(context.Background(), r.Hook())
	var calls []*shutdownCall
	panics := 0

	synctest.Wait() // the workers wait for tasks now
	for i := 2; i+1 < len(program); i += 2 {
		op, arg := program[i]%7, program[i+1]
		switch op {
		case 0, 1: // Go and TryGo
			task := &modelTask{how: arg % 5, polite: arg&16 != 0, key: arg >> 6, ctx: base, release: make(chan struct{})}
			if arg&8 != 0 {
				task.ctx, task.end = context.WithCancelCause(base)
			}
			if arg&32 != 0 && task.end != nil {
				task.end(errEnded)
			}
			startTask(t, p, m, task, op == 1)
		case 2: // a function returns
			if n := len(m.running); n > 0 {
				task := m.running[int(arg)%n]
				close(task.release)
				switch task.how {
				case 2:
					m.finish(task, check.ErrBoom)
				case 3:
					m.finish(task, &tick.PanicError{})
					panics++
				case 4:
					m.finish(task, tick.ErrGoexit)
				default:
					m.finish(task)
				}
			}
		case 3: // the context of a task ends
			if n := len(m.tasks); n > 0 {
				if task := m.tasks[int(arg)%n]; task.end != nil {
					task.end(errEnded)
				}
			}
		case 5: // Shutdown
			ctx, cancel := context.WithCancel(context.Background())
			call := &shutdownCall{cancel: cancel}
			calls = append(calls, call)
			go func() { call.err = p.Shutdown(ctx); call.done = true }()
			m.closed = true
		case 4: // Drain
			ctx, cancel := context.WithCancel(context.Background())
			call := &shutdownCall{cancel: cancel, drains: true}
			calls = append(calls, call)
			go func() { call.err = p.Drain(ctx); call.done = true }()
			m.closed = true
		case 6: // the context of a Shutdown ends
			if n := len(calls); n > 0 {
				call := calls[int(arg)%n]
				if !call.done {
					m.canceled = m.canceled || !call.drains
					call.left = call.drains
				}
				call.cancel()
			}
		}
		synctest.Wait()
		m.settle()
		compare(t, p, m, calls)
	}

	// End everything, and compare once more.
	go func() { _ = p.Shutdown(context.Background()) }()
	m.closed = true
	synctest.Wait()
	m.settle()
	for len(m.running) > 0 {
		task := m.running[0]
		task.how = 0
		close(task.release)
		m.finish(task)
		synctest.Wait()
		m.settle()
	}
	compare(t, p, m, calls)
	if r.Count() != panics {
		t.Fatalf("%d reports of %d panics", r.Count(), panics)
	}
	for i, c := range calls {
		c.cancel()
		if c.left {
			check.Is(t, c.err, context.Canceled)
			continue
		}
		if !c.done || (c.err != nil) != m.cut {
			t.Fatalf("Shutdown %d: done %v, %v. Cut: %v", i, c.done, c.err, m.cut)
		}
	}
}

func startTask(t *testing.T, p *pool.Pool, m *poolModel, task *modelTask, try bool) {
	f := func(ctx context.Context) (int, error) {
		task.runs++
		if task.polite {
			select {
			case <-task.release:
			case <-ctx.Done():
				return 0, context.Cause(ctx)
			}
		} else {
			<-task.release
		}
		switch task.how {
		case 2:
			return 0, check.ErrBoom
		case 3:
			panic("p")
		case 4:
			runtime.Goexit()
		}
		return 7, nil
	}
	if try {
		var accepted *tick.Task[int]
		var err error
		if task.key == 0 {
			accepted, err = p.TryGo(task.ctx, f)
		} else {
			accepted, err = p.TryGoKey(task.ctx, task.key, f)
		}
		switch {
		case task.ctx.Err() != nil:
			check.Is(t, err, errEnded)
		case m.closed:
			check.Is(t, err, pool.ErrClosed)
		case !m.fits(task):
			check.Is(t, err, pool.ErrFull)
		default:
			check.Nil(t, err)
			task.real = accepted
			m.tasks = append(m.tasks, task)
			m.accept(task) // settle gives it to a worker
			return
		}
		m.refused++
		check.Is(t, err, tick.ErrNotStarted)
		if accepted != nil {
			t.Fatal("got a task and an error")
		}
		return
	}
	m.tasks = append(m.tasks, task)
	go func() {
		if task.key == 0 {
			task.real = p.Go(task.ctx, f)
		} else {
			task.real = p.GoKey(task.ctx, task.key, f)
		}
	}()
	switch {
	case task.ctx.Err() != nil:
		m.refuse(task, errEnded)
	case m.closed:
		m.refuse(task, pool.ErrClosed)
	default:
		m.waiting = append(m.waiting, task)
	}
}

func compare(t *testing.T, p *pool.Pool, m *poolModel, calls []*shutdownCall) {
	t.Helper()
	want := pool.Stats{
		Running: len(m.running), Queued: m.queued(), Completed: m.completed, Failed: m.failed,
		Accepted: m.accepted, Dropped: m.dropped, Refused: m.refused,
	}
	if got := p.Stats(); got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	for i, task := range m.tasks {
		if (task.runs == 1) != task.ran || task.runs > 1 {
			t.Fatalf("task %d ran %d times, want %v", i, task.runs, task.ran)
		}
		if task.real == nil { // its caller still waits in Go
			if !slices.Contains(m.waiting, task) {
				t.Fatalf("Go of task %d has not returned", i)
			}
			continue
		}
		if !task.done {
			_, err := task.real.WaitContext(ended)
			check.Is(t, err, context.Canceled)
			continue
		}
		v, err := task.real.Wait()
		if (err == nil) != (len(task.errs) == 0) || (err == nil && v != 7) {
			t.Fatalf("task %d: got %d, %v, want %v", i, v, err, task.errs)
		}
		for _, e := range task.errs {
			if _, ok := errors.AsType[*tick.PanicError](e); ok {
				check.PanicError(t, err, "p", "p")
			} else {
				check.Is(t, err, e)
			}
		}
		if task.ran {
			check.NotIs(t, err, tick.ErrNotStarted)
		}
	}
	idle := m.closed && len(m.running)+m.queued() == 0
	for i, c := range calls {
		if c.done != (idle || c.left) {
			t.Fatalf("Shutdown %d: returned %v, want %v", i, c.done, idle)
		}
	}
}
