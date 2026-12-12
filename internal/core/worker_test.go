package core_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick/internal/check"
	"github.com/leonardomso/tick/internal/core"
)

var errClosed = errors.New("closed")

func TestDrain(t *testing.T) {
	for _, tt := range []struct {
		name     string
		canceled bool  // the cancel comes before the work ends
		err      error // of the work
		cut      bool
	}{
		{"work that ends in time", false, nil, false},
		{"work that fails in time", false, check.ErrBoom, false},
		{"work that ends after the cancel", true, nil, false},
		{"work that fails after the cancel", true, check.ErrBoom, true},
	} {
		check.Bubble(t, tt.name, func(t *testing.T) {
			d := core.NewDrain(errClosed, 1)
			ctx, cancel := context.WithCancelCause(context.Background())
			if !d.Start() {
				t.Fatal("work cannot start before the cancel")
			}
			d.Join() // a second user, which has no work
			interrupts := 0
			result := make(chan error, 2)
			go func() { result <- d.Await(ctx, "owner", func() { interrupts++ }) }()
			go func() { result <- d.Await(context.Background(), "owner", func() { t.Error("interrupt") }) }()
			synctest.Wait()
			if tt.canceled {
				cancel(check.ErrBoom)
				synctest.Wait()
				check.Is(t, context.Cause(d.Ctx), errClosed)
			}
			if len(result) > 0 {
				t.Fatal("Await returned before the owner was idle")
			}
			d.Leave()
			synctest.Wait()
			if len(result) > 0 {
				t.Fatal("Await returned before the last user had left")
			}
			d.End(tt.err)
			d.Leave()
			if interrupts != map[bool]int{true: 1}[tt.canceled] {
				t.Fatalf("%d interrupts", interrupts)
			}
			for range 2 {
				if err := <-result; (err != nil) != tt.cut {
					t.Fatalf("got %v", err)
				}
			}
			check.Is(t, context.Cause(d.Ctx), errClosed) // Await releases it in each case
			cancel(check.ErrBoom)
			// A later call gives the same answer, with the reason of its own context.
			err := d.Await(ctx, "owner", func() {})
			if !tt.cut {
				check.Nil(t, err)
				return
			}
			check.Is(t, err, context.Canceled)
			check.Is(t, err, check.ErrBoom)
		})
	}
}

func TestDrainDropsWork(t *testing.T) {
	check.Bubble(t, "that starts after the cancel", func(t *testing.T) {
		d := core.NewDrain(errClosed, 1)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		err := d.Await(ctx, "owner", func() {
			if d.Start() {
				t.Error("work can start after the cancel")
			}
			d.Leave()
		})
		check.Is(t, err, context.Canceled)
	})
}

// goexiter is a worker whose tasks end its goroutine.
type goexiter struct {
	tasks         atomic.Int64
	alive, widest atomic.Int64
	firsts        atomic.Int64
	ended         chan struct{}
}

func (w *goexiter) Work(first int) {
	if n := w.alive.Add(1); n > w.widest.Load() {
		w.widest.Store(n)
	}
	defer w.alive.Add(-1)
	if first != 0 {
		w.firsts.Add(1)
	}
	if n := w.tasks.Add(-1); n >= 0 {
		runtime.Goexit()
	}
}

func (w *goexiter) Ended() { close(w.ended) } // panics if it is called twice

func TestKeep(t *testing.T) {
	check.Bubble(t, "replaces the goroutine after each Goexit, and ends once", func(t *testing.T) {
		w := &goexiter{ended: make(chan struct{})}
		w.tasks.Store(1000)
		go core.Keep(w, 7)
		<-w.ended
		if w.widest.Load() != 1 || w.firsts.Load() != 1 {
			t.Fatalf("%d goroutines at the same time, and the first task ran %d times", w.widest.Load(), w.firsts.Load())
		}
	})
}

func TestGate(t *testing.T) {
	for range 200 {
		var g core.Gate
		g.Open()
		var closed atomic.Int64
		leave := func() {
			if g.Leave() {
				closed.Add(1)
			}
		}
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				for g.Enter() {
					if closed.Load() != 0 {
						t.Error("the gate let a user in after it closed")
					}
					leave()
					runtime.Gosched()
				}
			})
		}
		time.Sleep(time.Microsecond)
		leave()
		wg.Wait()
		if closed.Load() != 1 {
			t.Fatalf("closed %d times", closed.Load())
		}
	}
}

// TestExecEndings checks each way in which a function and its hook can end.
func TestExecEndings(t *testing.T) {
	ends := map[string]func(){"returns": func() {}, "panics": func() { panic("p") }, "exits": runtime.Goexit}
	for start, onStart := range ends {
		for run, onRun := range ends {
			for end, onEnd := range ends {
				check.Bubble(t, fmt.Sprintf("start %s, function %s, end %s", start, run, end), func(t *testing.T) {
					calls := ""
					hook := &core.Hook{
						TaskStart: func(ctx context.Context, _ core.TaskInfo) context.Context { calls += "s"; onStart(); return ctx },
						TaskEnd: func(_ context.Context, _ core.TaskInfo, err error) {
							calls += "e"
							if (err == nil) != (run == "returns") {
								t.Errorf("TaskEnd got %v", err)
							}
							onEnd()
						},
					}
					var v int
					var err error
					ended := make(chan struct{})
					go func() {
						defer close(ended)
						core.Exec(t.Context(), hook, "task", core.Single, func(context.Context) (int, error) { calls += "f"; onRun(); return 1, nil }, &v, &err)
					}()
					<-ended
					how := []string{start}
					if start == "returns" {
						how = append(how, run, end)
					}
					if want := map[bool]string{true: "sfe", false: "s"}[start == "returns"]; calls != want {
						t.Fatalf("calls %s, want %s", calls, want)
					}
					failed := false
					for _, h := range how {
						switch h {
						case "panics":
							check.PanicError(t, err, "task", "p")
							failed = true
						case "exits":
							check.Is(t, err, core.ErrGoexit)
							failed = true
						}
					}
					if (err != nil) != failed {
						t.Fatalf("got %v", err)
					}
				})
			}
		}
	}
}

// TestFinishReleasesEachWaiter finishes a task at the moment in which callers start
// to wait. A caller that nobody wakes would end the test with a deadlock.
func TestFinishReleasesEachWaiter(t *testing.T) {
	check.Bubble(t, "also one that comes at the same time", func(t *testing.T) {
		for i := range 5000 {
			var task core.Task[int]
			var wg sync.WaitGroup
			for range i % 4 {
				wg.Go(func() {
					_, err := task.Wait()
					check.Is(t, err, check.ErrBoom)
				})
			}
			wg.Go(func() {
				core.Fail(&task, check.ErrBoom)
				core.Finish(&task)
			})
			wg.Wait()
			_, err := task.Wait()
			check.Is(t, err, check.ErrBoom)
		}
	})
}
