package group_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

// reports has what a hook got.
type reports struct {
	mu     sync.Mutex
	lost   []error
	names  []string
	panics int
	stuck  []string
}

func (r *reports) hook() *tick.Hook {
	return &tick.Hook{
		Lost: func(_ context.Context, task tick.TaskInfo, err error) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.lost, r.names = append(r.lost, err), append(r.names, task.Name)
		},
		Panicked: func(context.Context, *tick.PanicError) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.panics++
		},
		Stuck: func(_ context.Context, task tick.TaskInfo) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.stuck = append(r.stuck, task.Name)
		},
	}
}

// drainFor calls Drain with a timeout.
func drainFor(t *testing.T, s *tick.Scope, d time.Duration) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), d)
	defer cancel()
	return s.Drain(ctx)
}

// wantRunning fails the test unless err says that these tasks still run.
func wantRunning(t *testing.T, err error, names ...string) {
	t.Helper()
	check.Is(t, err, context.DeadlineExceeded)
	unfinished, ok := errors.AsType[*tick.UnfinishedError](err)
	if !ok {
		t.Fatalf("got %v, without an UnfinishedError", err)
	}
	slices.Sort(unfinished.Running)
	if !slices.Equal(unfinished.Running, names) {
		t.Fatalf("got %q, want %q", unfinished.Running, names)
	}
	for _, name := range names {
		if !strings.Contains(err.Error(), name) {
			t.Fatalf("%q does not name %s", err, name)
		}
	}
}

func ended() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func TestScopeDrain(t *testing.T) {
	check.Bubble(t, "waits for the tasks, and runs the cleanups", func(t *testing.T) {
		s := tick.Open(t.Context(), 1)
		var order []string
		s.Group().Cleanup("clean", func(context.Context) error { order = append(order, "clean"); return errLate })
		s.Go("a", func(context.Context) (int, error) { time.Sleep(time.Second); order = append(order, "a"); return 0, nil })
		go s.Go("b", func(context.Context) (int, error) { order = append(order, "b"); return 0, nil }) // waits for the limit
		synctest.Wait()
		start := time.Now()
		err := drainFor(t, s, time.Minute)
		check.Elapsed(t, start, time.Second)
		check.Is(t, err, errLate)
		if got := strings.Join(order, " "); got != "a b clean" {
			t.Fatalf("got %s", got)
		}
		if again := s.Close(t.Context()); again != err {
			t.Fatalf("Close returned %v, and Drain %v", again, err)
		}
		check.Is(t, s.Context().Err(), context.Canceled) // the context is released
	})
	check.Bubble(t, "returns at its deadline, and the task goes on", func(t *testing.T) {
		s := tick.Open(t.Context(), 2)
		cleaned, finished := 0, false
		s.Group().Cleanup("clean", func(context.Context) error { cleaned++; return nil })
		s.Go("deaf", func(ctx context.Context) (int, error) {
			time.Sleep(time.Second)
			check.Nil(t, ctx.Err())
			finished = true
			return 0, nil
		})
		start := time.Now()
		err := drainFor(t, s, 50*time.Millisecond)
		check.Elapsed(t, start, 50*time.Millisecond)
		wantRunning(t, err, "deaf")
		check.NotIs(t, err, tick.ErrClosed)
		check.Nil(t, s.Context().Err())
		synctest.Wait()
		if stacks := allStacks(); strings.Contains(stacks, ".Drain") {
			t.Fatalf("a goroutine of Drain is left:\n%s", stacks)
		}
		if cleaned != 0 {
			t.Fatal("the cleanup ran before the end of the task")
		}
		check.Nil(t, s.Close(t.Context()))
		check.Nil(t, drainFor(t, s, time.Second))
		if !finished || cleaned != 1 {
			t.Fatalf("finished is %v, and the cleanup ran %d times", finished, cleaned)
		}
	})
	check.Bubble(t, "without another call, no cleanup runs, and the context ends", func(t *testing.T) {
		s := tick.Open(t.Context(), 1)
		s.Group().Cleanup("clean", func(context.Context) error { t.Error("ran"); return nil })
		s.Go("a", check.After(time.Second))
		wantRunning(t, drainFor(t, s, time.Millisecond), "a")
		<-s.Context().Done()
	})
	check.Bubble(t, "matches the cause of its context", func(t *testing.T) {
		s := tick.Open(t.Context(), 1)
		s.Go("a", check.After(time.Second))
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(check.ErrBoom)
		err := s.Drain(ctx)
		check.Is(t, err, context.Canceled)
		check.Is(t, err, check.ErrBoom)
		check.Nil(t, s.Close(t.Context()))
	})
	check.Bubble(t, "a second Drain waits longer", func(t *testing.T) {
		s := tick.Open(t.Context(), 1)
		s.Go("a", check.After(time.Second))
		wantRunning(t, drainFor(t, s, time.Millisecond), "a")
		check.Nil(t, drainFor(t, s, time.Minute))
	})
	check.Bubble(t, "an end at the same time as the deadline is no false error", func(t *testing.T) {
		for range 200 {
			s := tick.Open(t.Context(), 1)
			s.Go("a", check.After(time.Second))
			ctx, cancel := context.WithCancel(t.Context())
			result := make(chan error)
			go func() { result <- s.Drain(ctx) }()
			synctest.Wait()
			time.Sleep(time.Second)
			cancel() // perhaps before the task, but then Drain must say so
			err := <-result
			if _, unfinished := errors.AsType[*tick.UnfinishedError](err); !unfinished && err != nil {
				t.Fatal(err)
			}
			check.Nil(t, s.Close(t.Context()))
		}
	})
}

func TestScopeDrainWithLoops(t *testing.T) {
	heartbeat := func(context.Context) error { return nil }
	check.Bubble(t, "after Cancel they are no failure", func(t *testing.T) {
		s := tick.Open(t.Context(), 2)
		tick.Every(s.Group(), "beat", time.Second, tick.RestartPolicy{}, heartbeat)
		tick.Loop(s.Group(), "loop", tick.RestartPolicy{}, func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
		time.Sleep(time.Minute)
		s.Cancel()
		check.Nil(t, drainFor(t, s, time.Second))
	})
	check.Bubble(t, "after Cancel it does not wait for one that is deaf", func(t *testing.T) {
		s := tick.Open(t.Context(), 1)
		tick.Loop(s.Group(), "loop", tick.RestartPolicy{}, func(context.Context) error { time.Sleep(time.Minute); return nil })
		synctest.Wait()
		s.Cancel()
		start := time.Now()
		wantRunning(t, drainFor(t, s, time.Second), "loop")
		check.Elapsed(t, start, time.Second)
		check.Nil(t, s.Close(t.Context()))
	})
	check.Bubble(t, "without Cancel it does not stop them", func(t *testing.T) {
		s := tick.Open(t.Context(), 1)
		tick.Every(s.Group(), "beat", time.Second, tick.RestartPolicy{}, heartbeat)
		wantRunning(t, drainFor(t, s, time.Minute), "beat")
		check.Nil(t, s.Context().Err())
		s.Cancel()
		check.Nil(t, s.Close(t.Context()))
	})
}

func TestScopeDrainRefuses(t *testing.T) {
	check.Bubble(t, "new tasks, while it waits and after its deadline", func(t *testing.T) {
		s := tick.Open(t.Context(), 1)
		refused := func() {
			t.Helper()
			_, err := s.Go("late", func(context.Context) (int, error) { t.Error("ran"); return 0, nil }).Wait()
			check.Is(t, err, tick.ErrClosed)
			check.Is(t, err, tick.ErrNotStarted)
			tick.Loop(s.Group(), "late-loop", tick.RestartPolicy{}, func(context.Context) error { t.Error("looped"); return nil })
		}
		s.Go("a", check.After(time.Hour))
		ran := false
		go s.Go("b", func(context.Context) (int, error) { ran = true; return 0, nil }) // waits for the limit
		synctest.Wait()
		result := make(chan error)
		go func() { result <- drainFor(t, s, time.Minute) }()
		synctest.Wait()
		refused()
		wantRunning(t, <-result, "a")
		refused()
		check.Nil(t, s.Close(t.Context()))
		if !ran {
			t.Fatal("b did not run")
		}
	})
	check.Bubble(t, "with a context that has ended", func(t *testing.T) {
		s := tick.Open(t.Context(), 2)
		s.Go("a", check.After(time.Hour))
		synctest.Wait()
		start := time.Now()
		err := s.Drain(ended())
		check.Elapsed(t, start, 0)
		check.Is(t, err, context.Canceled)
		if _, ok := errors.AsType[*tick.UnfinishedError](err); !ok {
			t.Fatalf("got %v", err)
		}
		_, err = s.Go("late", check.Value(1)).Wait()
		check.Is(t, err, tick.ErrClosed)
		check.Nil(t, s.Context().Err())
		check.Nil(t, s.Close(t.Context()))
	})
}

// The owner has waited for each task, so it knows that they have ended. A worker can still
// be on its way out then, and Drain must not call that unfinished.
func TestScopeDrainAfterTheLastTask(t *testing.T) {
	for range 5000 {
		s := tick.Open(context.Background(), 2)
		cleaned := false
		s.Group().Cleanup("clean", func(context.Context) error { cleaned = true; return nil })
		_, _ = s.Go("a", check.Value(1)).Wait()
		bad := s.Go("b", check.Failure(check.ErrBoom))
		_, _ = bad.Wait()
		err := s.Drain(ended())
		if err != check.ErrBoom || !cleaned { // it must be that error alone
			t.Fatalf("got %v, and cleaned is %v", err, cleaned)
		}
	}
	for range 5000 { // the same beside a task that runs
		s := tick.Open(context.Background(), 2)
		release, started := make(chan struct{}), make(chan struct{})
		s.Go("slow", func(context.Context) (int, error) { close(started); <-release; return 0, nil })
		<-started
		_, _ = s.Go("a", check.Value(1)).Wait()
		unfinished, _ := errors.AsType[*tick.UnfinishedError](s.Drain(ended()))
		if !slices.Equal(unfinished.Running, []string{"slow"}) {
			t.Fatalf("got %q", unfinished.Running)
		}
		close(release)
		check.Nil(t, s.Close(context.Background()))
	}
	empty := tick.Open(t.Context(), 1)
	check.Nil(t, empty.Drain(ended()))
	check.Is(t, empty.Context().Err(), context.Canceled) // the context is released
}

func TestScopeDrainReports(t *testing.T) {
	check.Bubble(t, "a failure before the deadline is in the error", func(t *testing.T) {
		var r reports
		s := tick.Open(tick.WithHook(t.Context(), r.hook()), 3)
		s.Go("slow", check.After(time.Hour))
		s.Go("slower", check.After(2*time.Hour))
		synctest.Wait()
		s.Go("bad", check.Failure(check.ErrBoom))
		err := drainFor(t, s, time.Minute)
		check.Is(t, err, check.ErrBoom)
		wantRunning(t, err, "slow", "slower")
		check.Is(t, s.Close(t.Context()), check.ErrBoom)
		if len(r.lost) != 0 {
			t.Fatalf("got %v", r.lost)
		}
	})
	check.Bubble(t, "a failure after the deadline goes to Lost at once", func(t *testing.T) {
		var r reports
		s := tick.Open(tick.WithHook(t.Context(), r.hook()), 2)
		s.Go("bad", func(context.Context) (int, error) { time.Sleep(time.Hour); return 0, errLate })
		s.Go("canceled", check.UntilCanceled) // by the failure, so it is none
		wantRunning(t, drainFor(t, s, time.Minute), "bad", "canceled")
		time.Sleep(time.Hour)
		synctest.Wait()
		if len(r.lost) != 1 || !errors.Is(r.lost[0], errLate) || r.names[0] != "bad" {
			t.Fatalf("got %v of %v", r.lost, r.names)
		}
		err := s.Close(t.Context())
		check.Is(t, err, errLate)
		check.NotIs(t, err, context.Canceled)
		if len(r.lost) != 1 {
			t.Fatalf("got %v", r.lost)
		}
	})
	check.Bubble(t, "a Goexit after the deadline", func(t *testing.T) {
		var r reports
		s := tick.Open(tick.WithHook(t.Context(), r.hook()), 1)
		s.Go("exits", func(context.Context) (int, error) { time.Sleep(time.Hour); runtime.Goexit(); return 0, nil })
		wantRunning(t, drainFor(t, s, time.Minute), "exits")
		check.Is(t, s.Close(t.Context()), tick.ErrGoexit)
		if len(r.lost) != 1 || !errors.Is(r.lost[0], tick.ErrGoexit) {
			t.Fatalf("got %v", r.lost)
		}
	})
	check.Bubble(t, "a failure of a loop after the deadline", func(t *testing.T) {
		var r reports
		s := tick.Open(tick.WithHook(t.Context(), r.hook()), 1)
		tick.Loop(s.Group(), "loop", tick.RestartPolicy{}, func(context.Context) error { time.Sleep(time.Hour); return errLate })
		wantRunning(t, drainFor(t, s, time.Minute), "loop")
		check.Is(t, s.Close(t.Context()), errLate)
		if len(r.lost) != 1 || r.names[0] != "loop" {
			t.Fatalf("got %v of %v", r.lost, r.names)
		}
	})
	check.Bubble(t, "a cancel after the deadline is not lost", func(t *testing.T) {
		var r reports
		s := tick.Open(tick.WithHook(t.Context(), r.hook()), 1)
		s.Go("a", check.UntilCanceled)
		wantRunning(t, drainFor(t, s, time.Minute), "a")
		s.Cancel()
		check.Nil(t, s.Close(t.Context()))
		if len(r.lost) != 0 {
			t.Fatalf("got %v", r.lost)
		}
	})
	check.Bubble(t, "a panic after the deadline goes to Panicked only", func(t *testing.T) {
		var r reports
		s := tick.Open(tick.WithHook(t.Context(), r.hook()), 1)
		s.Go("bad", func(context.Context) (int, error) { time.Sleep(time.Hour); panic("oops") })
		wantRunning(t, drainFor(t, s, time.Minute), "bad")
		time.Sleep(time.Hour)
		synctest.Wait()
		if r.panics != 1 || len(r.lost) != 0 {
			t.Fatalf("got %d panics and %v", r.panics, r.lost)
		}
		check.PanicError(t, s.Close(t.Context()), "bad", "oops")
		if r.panics != 1 {
			t.Fatalf("got %d panics", r.panics)
		}
	})
	check.Bubble(t, "a failure beside a panic goes to Lost", func(t *testing.T) {
		var r reports
		hook := r.hook()
		hook.TaskEnd = func(context.Context, tick.TaskInfo, error) { panic("oops") }
		s := tick.Open(tick.WithHook(t.Context(), hook), 1)
		s.Go("bad", func(context.Context) (int, error) { time.Sleep(time.Hour); return 0, errLate })
		wantRunning(t, drainFor(t, s, time.Minute), "bad")
		_ = s.Close(t.Context())
		if r.panics != 1 || len(r.lost) != 1 || r.lost[0] != errLate { // it must be that error alone
			t.Fatalf("got %d panics and %v", r.panics, r.lost)
		}
	})
	for name, lost := range map[string]func(context.Context, tick.TaskInfo, error){
		"calls Goexit": func(context.Context, tick.TaskInfo, error) { runtime.Goexit() },
		"panics":       func(context.Context, tick.TaskInfo, error) { panic("in Lost") },
		"is nil":       nil,
	} {
		check.Bubble(t, "a Lost that "+name+" does no harm", func(t *testing.T) {
			logs := check.CaptureLogs(t)
			s := tick.Open(tick.WithHook(t.Context(), &tick.Hook{Lost: lost}), 1)
			s.Go("bad", func(context.Context) (int, error) { time.Sleep(time.Hour); return 0, errLate })
			wantRunning(t, drainFor(t, s, time.Minute), "bad")
			check.Is(t, s.Close(t.Context()), errLate)
			if got := logs.Lost(); name != "calls Goexit" && !slices.Equal(got, []string{"bad"}) {
				t.Fatalf("the log got %q", got)
			}
		})
	}
	check.Bubble(t, "a hook that blocks does not hold back a Drain", func(t *testing.T) {
		release := make(chan struct{})
		hook := &tick.Hook{Panicked: func(context.Context, *tick.PanicError) { <-release }}
		s := tick.Open(tick.WithHook(t.Context(), hook), 1)
		_, _ = s.Go("bad", check.Panicking("oops")).Wait()
		start := time.Now()
		wantRunning(t, drainFor(t, s, time.Second), "bad")
		check.Elapsed(t, start, time.Second)
		close(release)
		check.PanicError(t, s.Close(t.Context()), "bad", "oops")
	})
	check.Bubble(t, "also not if it got a lost error", func(t *testing.T) {
		release := make(chan struct{})
		hook := &tick.Hook{Lost: func(context.Context, tick.TaskInfo, error) { <-release }}
		s := tick.Open(tick.WithHook(t.Context(), hook), 1)
		s.Go("bad", func(context.Context) (int, error) { time.Sleep(time.Minute); return 0, errLate })
		wantRunning(t, drainFor(t, s, time.Second), "bad")
		time.Sleep(time.Hour)
		wantRunning(t, drainFor(t, s, time.Second), "bad")
		close(release)
		check.Is(t, s.Close(t.Context()), errLate)
	})
}

func TestScopeDrainNamesStuckTasks(t *testing.T) {
	check.Bubble(t, "once, also with several calls at the same time", func(t *testing.T) {
		var r reports
		s := tick.Open(tick.WithHook(t.Context(), r.hook()), 1)
		s.Go("deaf", check.After(time.Hour))
		synctest.Wait()
		s.Cancel()
		var wg sync.WaitGroup
		for range 3 {
			wg.Go(func() { wantRunning(t, drainFor(t, s, time.Minute), "deaf") })
		}
		wg.Wait()
		check.Nil(t, s.Close(t.Context()))
		if !slices.Equal(r.stuck, []string{"deaf"}) {
			t.Fatalf("got %v", r.stuck)
		}
	})
	check.Bubble(t, "in a later call, if the first one had no time", func(t *testing.T) {
		stuck := check.NewStuck()
		s := tick.Open(tick.WithHook(t.Context(), stuck.Hook()), 1)
		s.Go("deaf", check.After(time.Hour))
		synctest.Wait()
		s.Cancel()
		wantRunning(t, drainFor(t, s, time.Second), "deaf")
		check.Nil(t, s.Close(t.Context()))
		stuck.Got(t, "deaf at 11s")
	})
	check.Bubble(t, "also if a shorter call leaves before", func(t *testing.T) {
		stuck := check.NewStuck()
		s := tick.Open(tick.WithHook(t.Context(), stuck.Hook()), 1)
		s.Go("deaf", check.After(time.Hour))
		synctest.Wait()
		s.Cancel()
		go func() { wantRunning(t, drainFor(t, s, time.Second), "deaf") }()
		check.Nil(t, s.Close(t.Context()))
		stuck.Got(t, "deaf at 10s")
	})
	check.Bubble(t, "a Stuck that blocks does not hold back a Drain", func(t *testing.T) {
		release := make(chan struct{})
		calls := 0
		hook := &tick.Hook{Stuck: func(context.Context, tick.TaskInfo) { calls++; <-release }}
		s := tick.Open(tick.WithHook(t.Context(), hook), 1)
		s.Go("deaf", check.After(time.Hour))
		synctest.Wait()
		s.Cancel()
		start := time.Now()
		var wg sync.WaitGroup
		for range 2 {
			wg.Go(func() { wantRunning(t, drainFor(t, s, time.Minute), "deaf") })
		}
		wg.Wait()
		check.Elapsed(t, start, time.Minute)
		wantRunning(t, drainFor(t, s, time.Minute), "deaf") // and the hook gets no second call
		check.Elapsed(t, start, 2*time.Minute)
		time.AfterFunc(2*time.Hour, func() { close(release) })
		check.Nil(t, s.Close(t.Context()))
		check.Elapsed(t, start, 2*time.Hour+2*time.Minute) // Close owns the report, and waits for it
		if calls != 1 {
			t.Fatalf("got %d calls", calls)
		}
	})
	check.Bubble(t, "not without a cancel", func(t *testing.T) {
		var r reports
		s := tick.Open(tick.WithHook(t.Context(), r.hook()), 1)
		s.Go("slow", check.After(time.Hour))
		check.Nil(t, drainFor(t, s, 2*time.Hour))
		if len(r.stuck) != 0 {
			t.Fatalf("got %v", r.stuck)
		}
	})
}

// TestScopeDrainUnderLoad calls everything at the same time. Each task runs to its end or is
// refused, each failure is in an error or in Lost, and the cleanups run once.
func TestScopeDrainUnderLoad(t *testing.T) {
	for range 300 {
		var r reports
		s := tick.Open(tick.WithHook(context.Background(), r.hook()), tick.Limit(1+rand.IntN(3)))
		var ran, answered, refused, cleaned, running atomic.Int64
		s.Group().Cleanup("clean", func(context.Context) error {
			cleaned.Add(1)
			if n := running.Load(); n != 0 {
				t.Errorf("a cleanup ran beside %d tasks", n)
			}
			return nil
		})
		f := func(ctx context.Context) (int, error) {
			running.Add(1)
			defer running.Add(-1)
			runtime.Gosched()
			if ctx.Err() != nil {
				t.Error("canceled")
			}
			ran.Add(1)
			return 0, nil
		}
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				for range 10 {
					_, err := s.Go("t", f).Wait()
					switch {
					case err == nil:
						answered.Add(1)
					case errors.Is(err, tick.ErrClosed) && errors.Is(err, tick.ErrNotStarted):
						refused.Add(1)
					default:
						t.Errorf("got %v", err)
					}
				}
			})
		}
		for i := range 4 {
			wg.Go(func() {
				time.Sleep(time.Duration(rand.IntN(50)) * time.Microsecond)
				if i == 0 {
					check.Nil(t, s.Close(context.Background()))
					return
				}
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(rand.IntN(50))*time.Microsecond)
				defer cancel()
				err := s.Drain(ctx)
				if _, ok := errors.AsType[*tick.UnfinishedError](err); err != nil && !ok {
					t.Errorf("got %v", err)
				}
				if err == nil && (running.Load() != 0 || cleaned.Load() != 1) {
					t.Error("Drain returned nil too early")
				}
			})
		}
		wg.Wait()
		if ran.Load() != answered.Load() || answered.Load()+refused.Load() != 40 || cleaned.Load() != 1 {
			t.Fatalf("%d ran, %d were answered, %d were refused, %d cleanups", ran.Load(), answered.Load(), refused.Load(), cleaned.Load())
		}
	}
	for range 100 { // a goroutine needs a moment to end
		if !strings.Contains(allStacks(), "internal/group.(*") {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("goroutines are left:\n%s", allStacks())
}

// Calls that end together share one watch, and only one of them may stop it.
func TestScopeCallsLeaveTogether(t *testing.T) {
	for range 5000 {
		s := tick.Open(context.Background(), 1)
		started, release := make(chan struct{}), make(chan struct{})
		s.Go("a", func(context.Context) (int, error) { close(started); <-release; return 0, nil })
		<-started
		s.Cancel()
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() { check.Nil(t, s.Drain(context.Background())) })
		}
		runtime.Gosched()
		close(release)
		wg.Wait()
	}
}

// Each failure beside a Drain that gives up is in its error or goes to Lost, and never both.
func TestScopeDrainLosesNoFailure(t *testing.T) {
	const tasks = 8
	for range 3000 {
		var r reports
		s := tick.Open(tick.WithHook(context.Background(), r.hook()), tasks)
		var failures [tasks]error
		start := make(chan struct{})
		for i := range tasks {
			failures[i] = fmt.Errorf("failure %d", i)
			s.Go("bad", func(context.Context) (int, error) { <-start; return 0, failures[i] })
		}
		close(start)
		err := s.Drain(ended())
		final := s.Close(context.Background())
		lost := errors.Join(r.lost...)
		_, unfinished := errors.AsType[*tick.UnfinishedError](err)
		for _, failure := range failures {
			if !errors.Is(final, failure) {
				continue // the first failure came before this task, which never ran
			}
			if unfinished && errors.Is(err, failure) == errors.Is(lost, failure) {
				t.Fatalf("%v: Drain returned %v, and Lost got %v", failure, err, lost)
			}
		}
	}
}
