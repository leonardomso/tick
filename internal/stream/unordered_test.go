package stream_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"weak"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/internal/check"
)

func TestUnorderedYieldsResultsWhenReady(t *testing.T) {
	check.Bubble(t, "in the order in which the calls end", func(t *testing.T) {
		start := time.Now()
		want := 4
		for n, err := range tick.StreamUnordered(t.Context(), 5, "u", streamInts(5), func(_ context.Context, n int) (int, error) {
			time.Sleep(time.Duration(5-n) * time.Second) // later items finish first
			return n, nil
		}) {
			check.Nil(t, err)
			if n != want {
				t.Errorf("got %d, want %d", n, want)
			}
			check.Elapsed(t, start, time.Duration(5-n)*time.Second)
			want--
		}
		if want != -1 {
			t.Errorf("%d results are missing", want+1)
		}
	})
	check.Bubble(t, "a slow item holds back neither the others nor items", func(t *testing.T) {
		const items = 50
		start := time.Now()
		var got []int
		for n, err := range tick.StreamUnordered(t.Context(), 2, "u", streamInts(items), func(_ context.Context, n int) (int, error) {
			if n == 0 {
				time.Sleep(time.Hour)
			}
			return n, nil
		}) {
			check.Nil(t, err)
			if got = append(got, n); len(got) == items-1 {
				check.Elapsed(t, start, 0)
			}
		}
		check.Elapsed(t, start, time.Hour)
		streamWant(t, got, append(slices.Collect(streamInts(items))[1:], 0))
	})
	check.Bubble(t, "while items blocks", func(t *testing.T) {
		start := time.Now()
		items := func(yield func(int) bool) {
			if yield(7) {
				time.Sleep(time.Hour)
			}
		}
		for n, err := range tick.StreamUnordered(t.Context(), 1, "u", items, streamDouble) {
			check.Nil(t, err)
			streamWant(t, []int{n}, []int{14})
			check.Elapsed(t, start, 0)
		}
	})
	check.Bubble(t, "no items", func(t *testing.T) {
		got, err := streamDrain(t, tick.StreamUnordered(t.Context(), 2, "u", streamInts(0), streamDouble))
		check.Nil(t, err)
		streamWant(t, got, nil)
	})
}

func TestUnorderedLimits(t *testing.T) {
	for _, limit := range []int64{1, 4} {
		check.Bubble(t, fmt.Sprintf("unread results and calls, limit %d", limit), func(t *testing.T) {
			var pulled, running atomic.Int64
			read := int64(0)
			for _, err := range tick.StreamUnordered(t.Context(), tick.Limit(limit), "u", streamEndless(&pulled), func(_ context.Context, n int) (int, error) {
				if now := running.Add(1); now > limit {
					t.Errorf("%d calls run at once", now)
				}
				defer running.Add(-1)
				time.Sleep(time.Duration(n%7) * time.Second)
				return n, nil
			}) {
				check.Nil(t, err)
				read++
				synctest.Wait()
				if got, want := pulled.Load(), read+limit; got != want {
					t.Fatalf("after %d results items gave %d items, want %d", read, got, want)
				}
				if time.Sleep(time.Minute); read == 60 {
					break
				}
			}
		})
	}
	for _, limit := range []tick.Limit{0, -1} {
		check.Panics(t, func() { tick.StreamUnordered(t.Context(), limit, "u", streamInts(1), streamDouble) })
	}
}

func TestUnorderedStartsWhenRangeBegins(t *testing.T) {
	check.Bubble(t, "and again for the next range", func(t *testing.T) {
		var g streamGuard
		seq := tick.StreamUnordered(t.Context(), 2, "u", streamInts(3), g.wrap(streamDouble))
		synctest.Wait()
		if g.begun.Load() != 0 {
			t.Fatal("a call began before the range")
		}
		for range 2 {
			got, err := streamDrain(t, seq)
			check.Nil(t, err)
			slices.Sort(got)
			streamWant(t, got, []int{0, 2, 4})
		}
		var readers sync.WaitGroup
		for range 4 {
			readers.Go(func() {
				sum := 0
				for n, err := range seq {
					check.Nil(t, err)
					sum += n
				}
				if sum != 6 {
					t.Errorf("got the sum %d, want 6", sum)
				}
			})
		}
		readers.Wait()
		g.idle(t)
	})
}

// failureKind is a way in which a function can fail.
type failureKind struct {
	fail func() error
	want func(t *testing.T, err error, task string)
}

func failureKinds() map[string]failureKind {
	return map[string]failureKind{
		"error": {
			func() error { return check.ErrBoom },
			func(t *testing.T, err error, _ string) { t.Helper(); check.Is(t, err, check.ErrBoom) },
		},
		"error like a cancel": {
			func() error { return fmt.Errorf("the server hung up: %w: %w", check.ErrBoom, context.Canceled) },
			func(t *testing.T, err error, _ string) { t.Helper(); check.Is(t, err, check.ErrBoom) },
		},
		"error with a method that panics": {
			func() error { return badError{} },
			func(t *testing.T, err error, task string) { t.Helper(); check.PanicError(t, err, task, "Is") },
		},
		"panic": {
			func() error { panic("bad") },
			func(t *testing.T, err error, task string) { t.Helper(); check.PanicError(t, err, task, "bad") },
		},
		"panic with a cancel": {
			func() error { panic(context.Canceled) },
			func(t *testing.T, err error, task string) {
				t.Helper()
				check.PanicError(t, err, task, context.Canceled)
				check.NotIs(t, err, context.Canceled)
			},
		},
		"Goexit": {
			func() error { runtime.Goexit(); return nil },
			func(t *testing.T, err error, _ string) {
				t.Helper()
				check.Is(t, err, tick.ErrGoexit)
				check.NotIs(t, err, context.Canceled)
			},
		},
	}
}

type badError struct{}

func (badError) Error() string { return "bad error" }
func (badError) Is(error) bool { panic("Is") }

// Call 0 ends well before the failure, 1 fails, 2 succeeds after it in spite of the
// cancel, and the others watch their context.
func TestUnorderedFirstFailureInTimeIsTheLastValue(t *testing.T) {
	for name, kind := range failureKinds() {
		for _, pause := range []time.Duration{0, time.Hour} { // before the reader comes for the failure
			for _, later := range []bool{false, true} { // the parent ends after the failure
				check.Bubble(t, fmt.Sprintf("%s, pause %v, ctx ends later %v", name, pause, later), func(t *testing.T) {
					var r check.Reports
					var g streamGuard
					stop := errors.New("stop")
					ctx, cancel := context.WithCancelCause(tick.WithHook(t.Context(), r.Hook()))
					defer cancel(nil)
					if later {
						time.AfterFunc(time.Minute, func() { cancel(stop) })
					}
					start := time.Now()
					given := 0
					items := func(yield func(int) bool) {
						for given = 1; yield(given - 1); given++ {
						}
					}
					f := func(ctx context.Context, n int) (int, error) {
						switch n {
						case 0:
							return n, nil
						case 1:
							time.Sleep(time.Second)
							return -1, kind.fail()
						case 2:
							time.Sleep(2 * time.Second)
							return n, nil
						default:
							_, err := check.UntilCanceled(ctx)
							check.Elapsed(t, start, time.Second) // the failure cancels it at once
							return 0, err
						}
					}
					var got []int
					var failure error
					for n, err := range tick.StreamUnordered(ctx, 4, "u", items, g.wrap(f)) {
						if failure != nil {
							t.Fatalf("got %d, %v after the error", n, err)
						}
						if failure = err; err == nil {
							got = append(got, n)
							if time.Sleep(pause); pause > 0 {
								continue
							}
							synctest.Wait()
						} else if pause == 0 {
							check.Elapsed(t, start, time.Second) // it does not wait for call 2
						}
					}
					g.idle(t)
					kind.want(t, failure, "u[1]")
					check.NotIs(t, failure, stop) // it came before that
					streamWant(t, got, append([]int{0}, got[1:]...))
					if slices.Contains(got, 2) {
						t.Error("got a result that came after the failure")
					}
					streamUnseen(t, &r)
					if given != 5 || g.begun.Load() != 5 { // the place of item 0 was free again
						t.Errorf("items gave %d items, and %d began, want 5", given, g.begun.Load())
					}
				})
			}
		}
	}
}

func TestUnorderedKeepsResultsFromBeforeTheFailure(t *testing.T) {
	check.Bubble(t, "also if the reader is slow", func(t *testing.T) {
		got, failure := []int(nil), error(nil)
		for n, err := range tick.StreamUnordered(t.Context(), 4, "u", streamInts(9), func(_ context.Context, n int) (int, error) {
			time.Sleep(time.Duration(n) * time.Second)
			if n == 3 {
				return 0, check.ErrBoom
			}
			return n, nil
		}) {
			if failure = err; err == nil {
				got = append(got, n)
			}
			time.Sleep(time.Minute)
		}
		check.Is(t, failure, check.ErrBoom)
		streamWant(t, got, []int{0, 1, 2})
	})
}

func TestUnorderedSeveralFailures(t *testing.T) {
	for _, order := range [][3]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}} {
		for _, kind := range []string{"error", "panic"} {
			check.Bubble(t, fmt.Sprintf("%s, end at %v", kind, order), func(t *testing.T) {
				var r check.Reports
				first := slices.Index(order[:], 0)
				ctx := tick.WithHook(t.Context(), r.Hook())
				got, err := streamDrain(t, tick.StreamUnordered(ctx, 3, "u", streamInts(3), func(_ context.Context, n int) (int, error) {
					time.Sleep(time.Duration(order[n]+1) * time.Second)
					if kind == "panic" {
						panic(n)
					}
					return 0, fmt.Errorf("call %d: %w", n, check.ErrBoom)
				}))
				streamWant(t, got, nil)
				if kind == "error" {
					check.Is(t, err, check.ErrBoom)
					if want := fmt.Sprintf("call %d: boom", first); err.Error() != want {
						t.Errorf("got %q, want %q", err, want)
					}
					streamUnseen(t, &r)
					return
				}
				check.PanicError(t, err, fmt.Sprintf("u[%d]", first), first)
				unseen := slices.Delete([]string{"u[0]", "u[1]", "u[2]"}, first, first+1)
				streamUnseen(t, &r, unseen...)
			})
		}
	}
}

func TestUnorderedFailureInItems(t *testing.T) {
	for name, kind := range failureKinds() {
		if name == "error" || name == "error like a cancel" || name == "error with a method that panics" {
			continue
		}
		for _, limit := range []tick.Limit{3, 16} {
			check.Bubble(t, fmt.Sprintf("%s, limit %d", name, limit), func(t *testing.T) {
				start := time.Now()
				var g streamGuard
				var r check.Reports
				items := func(yield func(int) bool) {
					for i := range 3 {
						yield(i)
						time.Sleep(time.Second)
					}
					_ = kind.fail()
				}
				seq := tick.StreamUnordered(tick.WithHook(t.Context(), r.Hook()), limit, "u", items, g.wrap(func(ctx context.Context, n int) (int, error) {
					switch n {
					case 1:
						_, err := check.UntilCanceled(ctx)
						check.Elapsed(t, start, 3*time.Second)
						return 0, err
					case 2:
						time.Sleep(time.Hour) // it ignores the cancel
					}
					return n, nil
				}))
				var got []int
				var failure error
				for n, err := range seq {
					if failure != nil {
						t.Fatalf("got %d, %v after the error", n, err)
					}
					if failure = err; err == nil {
						got = append(got, n)
						continue
					}
					check.Elapsed(t, start, 3*time.Second) // at once, and not after call 2
				}
				kind.want(t, failure, "u[3]")
				streamWant(t, got, []int{0})
				g.idle(t)
				streamUnseen(t, &r)
			})
		}
	}
	check.Bubble(t, "after a failure of a call, it goes to the hook", func(t *testing.T) {
		var r check.Reports
		items := func(yield func(int) bool) {
			yield(0)
			time.Sleep(time.Second)
			panic("items")
		}
		_, err := streamDrain(t, tick.StreamUnordered(tick.WithHook(t.Context(), r.Hook()), 2, "u", items, failingCall(check.ErrBoom)))
		check.Is(t, err, check.ErrBoom)
		streamUnseen(t, &r, "u[1]")
	})
	check.Bubble(t, "that is nil", func(t *testing.T) {
		_, err := streamDrain(t, tick.StreamUnordered(t.Context(), 1, "u", nil, streamDouble))
		if p, ok := errors.AsType[*tick.PanicError](err); !ok || p.Task != "u[0]" {
			t.Fatalf("got error %v, want the panic of u[0]", err)
		}
	})
}

// TestUnorderedFailureInItemsIsOneStep uses real time. A call can see the cancel of the
// group at once, and end before items has done the rest. It must not become the first
// failure.
func TestUnorderedFailureInItemsIsOneStep(t *testing.T) {
	for range 3000 {
		items := func(yield func(int) bool) {
			yield(0)
			yield(1)
			runtime.Gosched()
			runtime.Goexit()
		}
		_, err := streamDrain(t, tick.StreamUnordered(t.Context(), 3, "u", items, func(ctx context.Context, _ int) (int, error) {
			for ctx.Err() == nil { // faster than a wait for Done
				runtime.Gosched()
			}
			return 0, ctx.Err()
		}))
		check.Is(t, err, tick.ErrGoexit)
	}
}

// failingCall is a call that fails with err.
func failingCall(err error) func(context.Context, int) (int, error) {
	return func(context.Context, int) (int, error) { return 0, err }
}

func TestUnorderedGoexitWithLimitOne(t *testing.T) {
	check.Bubble(t, "ends the only worker", func(t *testing.T) {
		var g streamGuard
		_, err := streamDrain(t, tick.StreamUnordered(t.Context(), 1, "u", streamInts(6), g.wrap(func(context.Context, int) (int, error) {
			runtime.Goexit()
			return 0, nil
		})))
		check.Is(t, err, tick.ErrGoexit)
		if g.begun.Load() != 1 {
			t.Errorf("%d calls began, want 1", g.begun.Load())
		}
	})
}

func TestUnorderedContextEnds(t *testing.T) {
	stop := errors.New("stop")
	const items = 5
	for _, limit := range streamLimits(items) {
		for at := range items + 1 { // the number of results before the cancel
			for _, polite := range []bool{true, false} {
				check.Bubble(t, fmt.Sprintf("limit %d, after %d, calls that watch ctx: %v", limit, at, polite), func(t *testing.T) {
					ctx, cancel := context.WithCancelCause(t.Context())
					defer cancel(nil)
					if at == 0 {
						cancel(stop)
					}
					var g streamGuard
					var got []int
					var failure error
					for n, err := range tick.StreamUnordered(ctx, limit, "u", streamInts(items), g.wrap(func(ctx context.Context, n int) (int, error) {
						if n < at {
							return n, nil
						}
						_, err := check.UntilCanceled(ctx)
						if polite {
							return 0, err
						}
						return n, nil
					})) {
						if failure != nil {
							t.Fatalf("got %d, %v after the error", n, err)
						}
						if failure = err; err != nil {
							continue
						}
						if got = append(got, n); len(got) == at {
							synctest.Wait()
							cancel(stop)
						}
					}
					g.idle(t)
					slices.Sort(got)
					begun := int(g.begun.Load())
					if begun == items && (!polite || at == items) { // complete
						check.Nil(t, failure)
						streamWant(t, got, slices.Collect(streamInts(items)))
						return
					}
					if len(got) < min(at, begun) || len(got) > begun || (polite && len(got) != min(at, begun)) {
						t.Errorf("got the results %v of %d calls", got, begun)
					}
					check.Is(t, failure, context.Canceled)
					check.Is(t, failure, stop)
					if begun == 0 || !polite {
						check.Is(t, failure, tick.ErrNotStarted)
					}
				})
			}
		}
	}
	check.Bubble(t, "and cuts an item at once, while a call ignores it", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		time.AfterFunc(time.Second, func() { cancel(stop) })
		start := time.Now()
		var pulled atomic.Int64
		for n, err := range tick.StreamUnordered(ctx, 1, "u", streamEndless(&pulled), func(_ context.Context, n int) (int, error) {
			time.Sleep(time.Hour)
			return n, nil
		}) {
			check.Is(t, err, tick.ErrNotStarted)
			check.Is(t, err, stop)
			check.Elapsed(t, start, time.Second)
			streamWant(t, []int{n}, []int{0})
		}
		check.Elapsed(t, start, time.Hour)
	})
	check.Bubble(t, "a deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeoutCause(t.Context(), time.Second, stop)
		defer cancel()
		wait := func(ctx context.Context, _ int) (int, error) { return check.UntilCanceled(ctx) }
		_, err := streamDrain(t, tick.StreamUnordered(ctx, 2, "u", streamInts(3), wait))
		check.Is(t, err, context.DeadlineExceeded)
		check.Is(t, err, stop)
	})
	check.Bubble(t, "but not the error that came before it", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		for n, err := range tick.StreamUnordered(ctx, 2, "u", streamInts(2), func(_ context.Context, n int) (int, error) {
			if n == 0 {
				return 0, nil
			}
			time.Sleep(time.Second)
			return 0, check.ErrBoom
		}) {
			if n == 0 && err == nil {
				time.Sleep(time.Minute)
				cancel(stop)
				continue
			}
			check.Is(t, err, check.ErrBoom)
			check.NotIs(t, err, stop)
			check.NotIs(t, err, context.Canceled)
		}
	})
}

func TestUnorderedLeaveAtEachPosition(t *testing.T) {
	const items = 5
	ways := map[string]func(){
		"break":  nil,
		"panic":  func() { panic("body") },
		"Goexit": runtime.Goexit,
	}
	for name, leave := range ways {
		for _, limit := range streamLimits(items) {
			for at := range items {
				check.Bubble(t, fmt.Sprintf("%s, limit %d, at %d", name, limit, at), func(t *testing.T) {
					var r check.Reports
					var g streamGuard
					ctx := tick.WithHook(t.Context(), r.Hook())
					seq := tick.StreamUnordered(ctx, limit, "u", streamInts(items), g.wrap(func(ctx context.Context, n int) (int, error) {
						if n <= at {
							return n, nil
						}
						_, err := check.UntilCanceled(ctx)
						time.Sleep(time.Second) // the range waits for this
						if n == at+1 {
							panic("after the cancel")
						}
						return 0, err
					}))
					read := 0
					var escaped any
					var after int64
					done := make(chan struct{})
					go func() {
						defer close(done)
						defer func() { after = g.running.Load(); escaped = recover() }()
						for _, err := range seq {
							check.Nil(t, err)
							if read++; read <= at {
								continue
							}
							synctest.Wait()
							if leave == nil {
								break
							}
							leave()
						}
					}()
					<-done
					if after != 0 || read != at+1 {
						t.Errorf("%d calls ran after %d results", after, read)
					}
					if (escaped == "body") != (name == "panic") {
						t.Errorf("the panic %v left the range", escaped)
					}
					g.idle(t)
					if at+1 < items {
						streamUnseen(t, &r, fmt.Sprintf("u[%d]", at+1))
					} else {
						streamUnseen(t, &r)
					}
				})
			}
		}
	}
}

func TestUnorderedHook(t *testing.T) {
	ways := map[string]func(){"panic": func() { panic("hook") }, "Goexit": runtime.Goexit}
	for way, fail := range ways {
		for _, where := range []string{"TaskStart", "TaskEnd"} {
			check.Bubble(t, way+" in "+where, func(t *testing.T) {
				var starts, ends atomic.Int64
				hook := &tick.Hook{
					TaskStart: func(ctx context.Context, info tick.TaskInfo) context.Context {
						if info.Name != "u" {
							t.Errorf("got the name %q", info.Name)
						}
						if starts.Add(1) == 2 && where == "TaskStart" {
							fail()
						}
						return ctx
					},
					TaskEnd: func(context.Context, tick.TaskInfo, error) {
						if ends.Add(1) == 2 && where == "TaskEnd" {
							fail()
						}
					},
				}
				got, err := streamDrain(t, tick.StreamUnordered(tick.WithHook(t.Context(), hook), 1, "u", streamInts(3), streamDouble))
				streamWant(t, got, []int{0})
				if way == "panic" {
					check.PanicError(t, err, "u[1]", "hook")
				} else {
					check.Is(t, err, tick.ErrGoexit)
				}
			})
		}
	}
}

// TestUnorderedMemory uses real time, because a fake clock does not run the garbage
// collector.
func TestUnorderedMemory(t *testing.T) {
	type big struct{ _ [1 << 16]byte }
	const limit = 4
	var mu sync.Mutex
	var pointers []weak.Pointer[big]
	keep := func() *big {
		p := new(big)
		mu.Lock()
		defer mu.Unlock()
		pointers = append(pointers, weak.Make(p))
		return p
	}
	items := func(yield func(*big) bool) {
		for yield(keep()) {
		}
	}
	alive := func() (n int) {
		runtime.GC() //nolint:revive // this is the test
		mu.Lock()
		defer mu.Unlock()
		for _, p := range pointers {
			if p.Value() != nil {
				n++
			}
		}
		return n
	}
	// Each unread item has its input or its result. The body has one more, and items too.
	// A worker can hold both for a moment.
	const most = 2*limit + 2
	read := 0
	for _, err := range tick.StreamUnordered(t.Context(), limit, "u", items, func(_ context.Context, in *big) (*big, error) {
		runtime.KeepAlive(in)
		return keep(), nil
	}) {
		check.Nil(t, err)
		if read++; read < 100 {
			continue
		}
		n := alive()
		for tries := 0; n > most && tries < 100; tries++ {
			time.Sleep(time.Millisecond)
			n = alive()
		}
		if n > most {
			t.Errorf("%d items and results are alive, want at most %d", n, most)
		}
		if read == 110 {
			break
		}
	}
}

// TestUnorderedRace mixes success, failure, panic, Goexit and cancel, in real time and
// without a wait, so that the race detector sees many orders.
func TestUnorderedRace(t *testing.T) {
	for seed := range uint64(300) {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 1))
			const items = 64
			var kinds [items]int // 0 fails, 1 panics, 2 is Goexit, and the rest succeeds
			for i := range kinds {
				kinds[i] = rng.IntN(100)
			}
			limit, stopAt, cancelAt := tick.Limit(1+rng.IntN(5)), rng.IntN(80), rng.IntN(80)
			var r check.Reports
			var panics atomic.Int64
			var g streamGuard
			ctx, cancel := context.WithCancel(tick.WithHook(t.Context(), r.Hook()))
			defer cancel()
			seen := map[int]bool{}
			var last error
			for n, err := range tick.StreamUnordered(ctx, limit, "race", streamInts(items), g.wrap(func(_ context.Context, n int) (int, error) {
				switch kinds[n] {
				case 0:
					return 0, check.ErrBoom
				case 1:
					panics.Add(1)
					panic(n)
				case 2:
					runtime.Goexit()
				}
				return n, nil
			})) {
				if last != nil || (err == nil && seen[n]) {
					t.Fatalf("got %d, %v after %v, %v", n, err, seen, last)
				}
				if last = err; err != nil {
					continue
				}
				seen[n] = true
				if len(seen) == cancelAt {
					cancel()
				}
				if len(seen) == stopAt {
					break
				}
			}
			if n := g.running.Load(); n != 0 {
				t.Fatalf("%d calls run after the range", n)
			}
			if last == nil && len(seen) != items && len(seen) != stopAt {
				t.Fatalf("complete after %d results", len(seen))
			}
			shown := 0
			if _, ok := errors.AsType[*tick.PanicError](last); ok {
				shown = 1
			}
			if int(panics.Load()) != r.Count()+shown {
				t.Fatalf("%d panics, %d in the hook, %d in the loop", panics.Load(), r.Count(), shown)
			}
		})
	}
}
