package stream_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math"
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

// streamLimits are the limits that a test of n items needs: one at a time, some
// room, all at once, and more than there are.
func streamLimits(n int) []tick.Limit { return []tick.Limit{1, 2, tick.Limit(n), tick.NoLimit - 1} }

// streamGuard fails the test if one of its calls runs while nothing may.
type streamGuard struct{ running, begun atomic.Int64 }

func (g *streamGuard) wrap(f func(context.Context, int) (int, error)) func(context.Context, int) (int, error) {
	return func(ctx context.Context, n int) (int, error) {
		g.begun.Add(1)
		g.running.Add(1)
		defer g.running.Add(-1)
		return f(ctx, n)
	}
}

func (g *streamGuard) idle(t *testing.T) {
	t.Helper()
	begun := g.begun.Load()
	if n := g.running.Load(); n != 0 {
		t.Errorf("%d calls still run after the range", n)
	}
	time.Sleep(time.Hour) // a call that tick forgot would start or end now
	if n := g.begun.Load() - begun; n != 0 {
		t.Errorf("%d calls started after the range", n)
	}
}

// streamUnseen fails the test unless the hook got exactly these panics.
func streamUnseen(t *testing.T, r *check.Reports, tasks ...string) {
	t.Helper()
	got := make([]string, 0, len(tasks))
	for _, p := range r.Panics() {
		got = append(got, p.Task)
	}
	slices.Sort(got)
	if !slices.Equal(got, tasks) {
		t.Errorf("the hook got the panics of %v, want %v", got, tasks)
	}
}

func TestStreamFailureAtEachPosition(t *testing.T) {
	const items = 5
	kinds := map[string]struct {
		fail func() error
		want func(t *testing.T, err error, at int)
	}{
		"error": {
			func() error { return check.ErrBoom },
			func(t *testing.T, err error, _ int) { t.Helper(); check.Is(t, err, check.ErrBoom) },
		},
		"panic": {
			func() error { panic("bad") },
			func(t *testing.T, err error, at int) {
				t.Helper()
				check.PanicError(t, err, fmt.Sprintf("s[%d]", at), "bad")
			},
		},
		"panic with nil": {
			func() error { panic(nil) }, //nolint:govet // this is the test
			func(t *testing.T, err error, _ int) {
				t.Helper()
				p, ok := errors.AsType[*tick.PanicError](err)
				if !ok {
					t.Fatalf("got error %v, want a PanicError", err)
				}
				if _, ok := p.Value.(*runtime.PanicNilError); !ok {
					t.Fatalf("got the panic value %v, want a PanicNilError", p.Value)
				}
			},
		},
		"panic with a cancel": {
			func() error { panic(context.Canceled) },
			func(t *testing.T, err error, at int) {
				t.Helper()
				check.PanicError(t, err, fmt.Sprintf("s[%d]", at), context.Canceled)
				check.NotIs(t, err, context.Canceled)
			},
		},
		"Goexit": {
			func() error { runtime.Goexit(); return nil },
			func(t *testing.T, err error, _ int) { t.Helper(); check.Is(t, err, tick.ErrGoexit) },
		},
	}
	for name, kind := range kinds {
		for _, limit := range streamLimits(items) {
			for at := range items + 1 { // the last one is in items
				if at == items && name == "error" {
					continue // a sequence has no error
				}
				check.Bubble(t, fmt.Sprintf("%s, limit %d, at %d", name, limit, at), func(t *testing.T) {
					var r check.Reports
					var g streamGuard
					source := func(yield func(int) bool) {
						for i := range items {
							if !yield(i) {
								return
							}
						}
						if at == items {
							time.Sleep(time.Second) // the calls are done
							_ = kind.fail()
						}
					}
					seq := tick.Stream(tick.WithHook(t.Context(), r.Hook()), limit, "s", source, g.wrap(func(_ context.Context, n int) (int, error) {
						time.Sleep(time.Duration(n) * time.Millisecond)
						if n == at {
							return -1, kind.fail()
						}
						return n, nil
					}))
					got, err := streamDrain(t, seq)
					streamWant(t, got, slices.Collect(streamInts(at)))
					kind.want(t, err, at)
					g.idle(t)
					streamUnseen(t, &r)
				})
			}
		}
	}
}

func TestStreamLeaveAtEachPosition(t *testing.T) {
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
					seq := tick.Stream(tick.WithHook(t.Context(), r.Hook()), limit, "s", streamInts(items), g.wrap(func(ctx context.Context, n int) (int, error) {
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
					var after int64 // calls that run when the range has returned
					done := make(chan struct{})
					go func() {
						defer close(done)
						defer func() { after = g.running.Load(); escaped = recover() }()
						for n, err := range seq {
							check.Nil(t, err)
							if n != read {
								t.Errorf("got %d, want %d", n, read)
							}
							read++
							if n < at {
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
					if after != 0 {
						t.Errorf("%d calls ran when the range returned", after)
					}
					if read != at+1 {
						t.Errorf("the body ran %d times, want %d", read, at+1)
					}
					if (escaped == "body") != (name == "panic") {
						t.Errorf("the panic %v left the range", escaped)
					}
					g.idle(t)
					if at+1 < items {
						streamUnseen(t, &r, fmt.Sprintf("s[%d]", at+1))
					} else {
						streamUnseen(t, &r)
					}
				})
			}
		}
	}
}

func TestStreamCancelAtEachPosition(t *testing.T) {
	const items = 5
	stop := errors.New("stop")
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
					seq := tick.Stream(ctx, limit, "s", streamInts(items), g.wrap(func(ctx context.Context, n int) (int, error) {
						if n < at {
							return n, nil
						}
						_, err := check.UntilCanceled(ctx)
						if polite {
							return 0, err
						}
						return n, nil
					}))
					var got []int
					var failure error
					for n, err := range seq {
						if err != nil {
							failure = err
							continue
						}
						if got = append(got, n); len(got) == at {
							synctest.Wait()
							cancel(stop)
						}
					}
					g.idle(t)
					// What ran to its end in spite of the cancel is not cut.
					begun := int(g.begun.Load())
					want := begun
					if polite {
						want = min(at, begun)
					}
					streamWant(t, got, slices.Collect(streamInts(want)))
					if want == items {
						check.Nil(t, failure)
						return
					}
					check.Is(t, failure, context.Canceled)
					check.Is(t, failure, stop)
					if polite && begun > at {
						check.NotIs(t, failure, tick.ErrNotStarted)
					} else {
						check.Is(t, failure, tick.ErrNotStarted)
					}
				})
			}
		}
	}
	check.Bubble(t, "a deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeoutCause(t.Context(), time.Second, stop)
		defer cancel()
		_, err := streamDrain(t, tick.Stream(ctx, 2, "s", streamInts(3), func(ctx context.Context, _ int) (int, error) { return check.UntilCanceled(ctx) }))
		check.Is(t, err, context.DeadlineExceeded)
		check.Is(t, err, stop)
	})
}

func TestStreamItemsThatBlocks(t *testing.T) {
	check.Bubble(t, "until ctx ends, and then has no more", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(time.Minute, cancel)
		items := func(yield func(int) bool) {
			if yield(1) {
				<-ctx.Done()
			}
		}
		start := time.Now()
		got, err := streamDrain(t, tick.Stream(ctx, 2, "s", items, streamDouble))
		check.Nil(t, err) // the work is complete
		streamWant(t, got, []int{2})
		check.Elapsed(t, start, time.Minute)
	})
	check.Bubble(t, "and ignores ctx, so the range waits for it", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(time.Minute, cancel)
		items := func(yield func(int) bool) {
			if yield(1) {
				time.Sleep(time.Hour)
				yield(2)
			}
		}
		start := time.Now()
		got, err := streamDrain(t, tick.Stream(ctx, 2, "s", items, streamDouble))
		check.Is(t, err, tick.ErrNotStarted)
		check.Is(t, err, context.Canceled)
		streamWant(t, got, []int{2})
		check.Elapsed(t, start, time.Hour)
	})
	check.Bubble(t, "while a call fails", func(t *testing.T) {
		items := func(yield func(int) bool) {
			if yield(1) {
				time.Sleep(time.Hour)
				if yield(2) {
					t.Error("items was asked for more after a failure")
				}
			}
		}
		for _, err := range tick.Stream(t.Context(), 2, "s", items, func(context.Context, int) (int, error) { return 0, check.ErrBoom }) {
			check.Is(t, err, check.ErrBoom) // at once, and not after an hour
		}
	})
	check.Bubble(t, "while a panic waits for it", func(t *testing.T) {
		start := time.Now()
		items := func(yield func(int) bool) {
			yield(0) // false, if the panic came first
			time.Sleep(time.Hour)
		}
		for _, err := range tick.Stream(t.Context(), 2, "s", items, func(context.Context, int) (int, error) { panic("bad") }) {
			check.PanicError(t, err, "s[0]", "bad")
			check.Elapsed(t, start, 0)
		}
		check.Elapsed(t, start, time.Hour)
	})
}

// streamStubborn yields again after yield has returned false.
func streamStubborn(n int) iter.Seq[int] {
	return func(yield func(int) bool) {
		for i := range n {
			yield(i)
		}
	}
}

func TestStreamItemsThatYieldsAfterFalse(t *testing.T) {
	const message = "runtime error: range function continued iteration after function for loop body returned false"
	type call = func(context.Context, int) (int, error)
	run := func(ctx context.Context, f call, body func(int) bool) (*check.Reports, error) {
		var r check.Reports
		var last error
		for n, err := range tick.Stream(tick.WithHook(ctx, r.Hook()), 1, "s", streamStubborn(9), f) {
			if last = err; err == nil && !body(n) {
				break
			}
		}
		return &r, last
	}
	wantPanic := func(t *testing.T, p *tick.PanicError, task string) {
		t.Helper()
		if p.Task != task || fmt.Sprint(p.Value) != message {
			t.Fatalf("got %v, want the panic of Go in %s", p, task)
		}
	}
	check.Bubble(t, "after the reader left", func(t *testing.T) {
		r, err := run(t.Context(), streamDouble, func(int) bool { synctest.Wait(); return false })
		check.Nil(t, err)
		streamUnseen(t, r, "s[2]")
		wantPanic(t, r.Panics()[0], "s[2]")
	})
	check.Bubble(t, "after a failure", func(t *testing.T) {
		r, err := run(t.Context(), func(context.Context, int) (int, error) { return 0, check.ErrBoom }, nil)
		check.Is(t, err, check.ErrBoom)
		streamUnseen(t, r, "s[1]")
		wantPanic(t, r.Panics()[0], "s[1]")
	})
	check.Bubble(t, "after the cancel of ctx", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		r, err := run(ctx, streamDouble, func(int) bool { synctest.Wait(); cancel(); return true })
		p, ok := errors.AsType[*tick.PanicError](err)
		if !ok {
			t.Fatalf("got error %v, want a PanicError", err)
		}
		wantPanic(t, p, "s[2]")
		streamUnseen(t, r)
	})
}

func TestStreamTwoRanges(t *testing.T) {
	const items = 20
	check.Bubble(t, "at once", func(t *testing.T) {
		var running, highest atomic.Int64
		seq := tick.Stream(t.Context(), 3, "s", streamInts(items), func(_ context.Context, n int) (int, error) {
			now := running.Add(1)
			defer running.Add(-1)
			for old := highest.Load(); now > old && !highest.CompareAndSwap(old, now); old = highest.Load() {
			}
			time.Sleep(time.Millisecond)
			return n, nil
		})
		var readers sync.WaitGroup
		for reader := range 4 {
			readers.Go(func() {
				read := 0
				for n, err := range seq {
					if err != nil || n != read {
						t.Errorf("reader %d got %d, %v, want %d", reader, n, err, read)
					}
					if read++; read == 5*(reader+1) {
						break // the others go on
					}
				}
				if read != 5*(reader+1) {
					t.Errorf("reader %d got %d results", reader, read)
				}
			})
		}
		readers.Wait()
		if highest.Load() != 12 {
			t.Errorf("%d calls ran at once, want 3 for each of 4 ranges", highest.Load())
		}
	})
	check.Bubble(t, "one inside the other", func(t *testing.T) {
		seq := tick.Stream(t.Context(), 1, "s", streamInts(3), streamDouble)
		var got []int
		for a, err := range seq {
			check.Nil(t, err)
			for b, err := range seq {
				check.Nil(t, err)
				if b > a {
					break
				}
				got = append(got, 10*a+b)
			}
		}
		streamWant(t, got, []int{0, 20, 22, 40, 42, 44})
	})
	check.Bubble(t, "a return out of both", func(t *testing.T) {
		var g streamGuard
		seq := tick.Stream(t.Context(), 2, "s", streamInts(items), g.wrap(streamDouble))
		func() {
			for _, err := range seq {
				check.Nil(t, err)
				for _, err := range seq {
					check.Nil(t, err)
					return
				}
			}
		}()
		g.idle(t)
	})
	check.Bubble(t, "a stream as items, and one in each call", func(t *testing.T) {
		first := tick.Stream(t.Context(), 2, "a", streamInts(items), streamDouble)
		values := func(yield func(int) bool) {
			for n, err := range first {
				check.Nil(t, err)
				if !yield(n) {
					return
				}
			}
		}
		second := tick.Stream(t.Context(), 3, "b", values, func(ctx context.Context, n int) (int, error) {
			sum := 0
			for v, err := range tick.Stream(ctx, 2, "c", streamInts(n), streamDouble) {
				if err != nil {
					return 0, err
				}
				sum += v
			}
			return sum, nil
		})
		read := 0
		for sum, err := range second {
			check.Nil(t, err)
			if n := 2 * read; sum != n*(n-1) {
				t.Fatalf("got %d for %d", sum, n)
			}
			if read++; read == 10 {
				break // ends the streams inside too
			}
		}
	})
	check.Bubble(t, "a range of iter.Pull2", func(t *testing.T) {
		var g streamGuard
		next, stop := iter.Pull2(tick.Stream(t.Context(), 2, "s", streamInts(items), g.wrap(streamDouble)))
		for want := range 3 {
			if n, err, ok := next(); !ok || err != nil || n != 2*want {
				t.Fatalf("got %d, %v, %v", n, err, ok)
			}
		}
		stop()
		g.idle(t)
	})
}

func TestStreamLimitFarAboveTheItems(t *testing.T) {
	check.Bubble(t, "costs no memory", func(t *testing.T) {
		const limit = math.MaxInt32 - 1 // a place for each would not fit in memory
		got, err := streamDrain(t, tick.Stream(t.Context(), limit, "s", streamInts(50), streamDouble))
		check.Nil(t, err)
		if len(got) != 50 {
			t.Fatalf("got %d results, want 50", len(got))
		}
	})
}

// TestStreamMemory uses real time, because a fake clock does not run the garbage
// collector.
func TestStreamMemory(t *testing.T) {
	type big struct{ _ [1 << 16]byte }
	// collected runs the garbage collector until at most want of the pointers are alive.
	collected := func(pointers []weak.Pointer[big], want int) int {
		alive := math.MaxInt
		for range 100 {
			runtime.GC() //nolint:revive // this is the test
			alive = 0
			for _, p := range pointers {
				if p.Value() != nil {
					alive++
				}
			}
			if alive <= want {
				break
			}
			time.Sleep(time.Millisecond) // a worker can still hold its last call
		}
		return alive
	}
	for _, limit := range []tick.Limit{1, 4, 16} {
		t.Run(fmt.Sprint("limit ", limit), func(t *testing.T) {
			var mu sync.Mutex
			var inputs, results []weak.Pointer[big]
			items := func(yield func(*big) bool) {
				for {
					in := new(big)
					mu.Lock()
					inputs = append(inputs, weak.Make(in))
					mu.Unlock()
					if !yield(in) {
						return
					}
				}
			}
			f := func(_ context.Context, in *big) (*big, error) {
				out := new(big)
				mu.Lock()
				defer mu.Unlock()
				results = append(results, weak.Make(out))
				runtime.KeepAlive(in)
				return out, nil
			}
			read := 0
			for _, err := range tick.Stream(t.Context(), limit, "s", items, f) {
				check.Nil(t, err)
				if read++; read < 300 {
					continue
				}
				// The unread results, and the one that this body just got. One
				// more input is in the hands of items.
				most := int(limit) + 1
				mu.Lock()
				in, out := slices.Clone(inputs), slices.Clone(results)
				mu.Unlock()
				if n := collected(out, most); n > most {
					t.Errorf("%d results are alive after %d reads, want at most %d", n, read, most)
				}
				if n := collected(in, most); n > most {
					t.Errorf("%d inputs are alive after %d reads, want at most %d", n, read, most)
				}
				if read == 320 || t.Failed() { // a buffer can hold old results only at some reads
					break
				}
			}
			if n := collected(results, 0); n > 0 {
				t.Errorf("%d results are alive after the range", n)
			}
			if n := collected(inputs, 0); n > 0 {
				t.Errorf("%d inputs are alive after the range", n)
			}
		})
	}
}

func TestStreamSeveralFailures(t *testing.T) {
	// Each order in which three calls can end, and each set of them that fails.
	orders := [][3]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}}
	for _, order := range orders {
		for set := 1; set < 8; set++ {
			check.Bubble(t, fmt.Sprintf("end at %v, failures %03b", order, set), func(t *testing.T) {
				failures := [3]error{errors.New("0"), errors.New("1"), errors.New("2")}
				var g streamGuard
				var canceled atomic.Bool
				start := time.Now()
				got, err := streamDrain(t, tick.Stream(t.Context(), 3, "s", streamInts(3), g.wrap(func(ctx context.Context, n int) (int, error) {
					time.Sleep(time.Duration(order[n]+1) * time.Second)
					if set&(1<<n) != 0 {
						return 0, failures[n]
					}
					canceled.CompareAndSwap(false, ctx.Err() != nil && n == 0)
					return n, nil
				})))
				first := 0
				for set&(1<<first) == 0 {
					first++
				}
				streamWant(t, got, slices.Collect(streamInts(first)))
				check.Is(t, err, failures[first])
				for _, other := range failures[first+1:] {
					check.NotIs(t, err, other)
				}
				check.Elapsed(t, start, 3*time.Second) // all the calls started at once
				if canceled.Load() {
					t.Error("a later failure canceled an earlier call")
				}
				g.idle(t)
			})
		}
	}
	check.Bubble(t, "two panics, of which the reader gets one", func(t *testing.T) {
		var r check.Reports
		_, err := streamDrain(t, tick.Stream(tick.WithHook(t.Context(), r.Hook()), 3, "s", streamInts(3), func(_ context.Context, n int) (int, error) {
			time.Sleep(time.Duration(3-n) * time.Second)
			panic(n)
		}))
		check.PanicError(t, err, "s[0]", 0)
		streamUnseen(t, &r, "s[1]", "s[2]")
	})
	check.Bubble(t, "a panic of a group inside a call cancels the others", func(t *testing.T) {
		start := time.Now()
		_, err := streamDrain(t, tick.Stream(t.Context(), 3, "s", streamInts(3), func(ctx context.Context, n int) (int, error) {
			if n != 2 {
				return check.UntilCanceled(ctx)
			}
			return tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (int, error) {
				return g.Go("inner", check.Panicking("bad")).Wait()
			})
		}))
		check.PanicError(t, err, "inner", "bad")
		check.Elapsed(t, start, 0)
	})
}

// A call can fail with an error that only looks like a cancel, such as one of a
// server. The reader must get it, also if it comes for it after a real cancel.
func TestStreamFailureThatLooksLikeACancel(t *testing.T) {
	stop := errors.New("stop")
	ends := map[string]struct {
		end func(cancel context.CancelCauseFunc) error // after the failure
		log []string
	}{
		"a later panic":     {func(context.CancelCauseFunc) error { panic("later") }, []string{"s[2]"}},
		"the cancel of ctx": {func(cancel context.CancelCauseFunc) error { cancel(stop); return nil }, nil},
		"one more of them, and the cancel": {func(cancel context.CancelCauseFunc) error {
			time.AfterFunc(time.Second, func() { cancel(stop) })
			return fmt.Errorf("the next one too: %w", context.Canceled)
		}, nil},
	}
	for name, later := range ends {
		for _, pause := range []time.Duration{0, time.Minute} {
			check.Bubble(t, fmt.Sprintf("%s, reader pauses for %v", name, pause), func(t *testing.T) {
				var r check.Reports
				ctx, cancel := context.WithCancelCause(tick.WithHook(t.Context(), r.Hook()))
				defer cancel(nil)
				own := fmt.Errorf("the server closed the connection: %w", context.Canceled)
				var failure error
				for _, err := range tick.Stream(ctx, 3, "s", streamInts(3), func(_ context.Context, n int) (int, error) {
					time.Sleep(time.Duration(n) * time.Second)
					switch n {
					case 1:
						return 0, own
					case 2:
						return 0, later.end(cancel)
					}
					return n, nil
				}) {
					failure = err
					time.Sleep(pause)
				}
				check.Is(t, failure, own)
				check.NotIs(t, failure, stop)
				streamUnseen(t, &r, later.log...)
			})
		}
	}
}

func TestStreamHookThatFails(t *testing.T) {
	type callback = func()
	ways := map[string]callback{"panic": func() { panic("hook") }, "Goexit": runtime.Goexit}
	wants := func(t *testing.T, err error, way string) {
		t.Helper()
		if way == "panic" {
			check.PanicError(t, err, "s[1]", "hook")
			return
		}
		check.Is(t, err, tick.ErrGoexit)
	}
	for way, fail := range ways {
		for _, limit := range streamLimits(3) {
			check.Bubble(t, fmt.Sprintf("%s in TaskStart, limit %d", way, limit), func(t *testing.T) {
				var starts atomic.Int64
				var g streamGuard
				hook := &tick.Hook{TaskStart: func(ctx context.Context, _ tick.TaskInfo) context.Context {
					if starts.Add(1) == 2 {
						fail()
					}
					return ctx
				}}
				slowly := func(yield func(int) bool) { // so that the second start is item 1
					for i := range 3 {
						if !yield(i) {
							return
						}
						time.Sleep(time.Second)
					}
				}
				got, err := streamDrain(t, tick.Stream(tick.WithHook(t.Context(), hook), limit, "s", slowly, g.wrap(streamDouble)))
				wants(t, err, way)
				streamWant(t, got, []int{0})
				if g.begun.Load() != 1 {
					t.Errorf("%d calls began, want 1", g.begun.Load())
				}
			})
			check.Bubble(t, fmt.Sprintf("%s in TaskEnd, limit %d", way, limit), func(t *testing.T) {
				var ends atomic.Int64
				hook := &tick.Hook{TaskEnd: func(context.Context, tick.TaskInfo, error) {
					if ends.Add(1) == 2 {
						fail()
					}
				}}
				got, err := streamDrain(t, tick.Stream(tick.WithHook(t.Context(), hook), limit, "s", streamInts(3), func(_ context.Context, n int) (int, error) {
					time.Sleep(time.Duration(n) * time.Second)
					return n, nil
				}))
				wants(t, err, way)
				streamWant(t, got, []int{0})
			})
		}
		check.Bubble(t, way+" in Panicked", func(t *testing.T) {
			check.CaptureLogs(t)
			var g streamGuard
			var mu sync.Mutex
			reported := map[string]bool{}
			hook := &tick.Hook{Panicked: func(_ context.Context, p *tick.PanicError) {
				mu.Lock()
				reported[p.Task] = true
				mu.Unlock()
				if n := g.running.Load(); n != 0 {
					t.Errorf("%d calls ran during the report", n)
				}
				fail()
			}}
			returned := false
			done := make(chan struct{})
			go func() {
				defer close(done)
				for _, err := range tick.Stream(tick.WithHook(t.Context(), hook), 4, "s", streamInts(4), g.wrap(func(ctx context.Context, n int) (int, error) {
					if n == 0 {
						return 0, nil
					}
					<-ctx.Done()
					panic(n)
				})) {
					check.Nil(t, err)
					synctest.Wait()
					break
				}
				returned = true
			}()
			<-done
			if returned == (way == "Goexit") {
				t.Errorf("returned: %v", returned)
			}
			got := slices.Sorted(maps.Keys(reported))
			streamWant(t, got, []string{"s[1]", "s[2]", "s[3]"})
			g.idle(t)
		})
	}
}

func TestStreamWithoutFunctions(t *testing.T) {
	check.Bubble(t, "items is nil", func(t *testing.T) {
		_, err := streamDrain(t, tick.Stream(t.Context(), 1, "s", nil, streamDouble))
		if p, ok := errors.AsType[*tick.PanicError](err); !ok || p.Task != "s[0]" {
			t.Fatalf("got error %v, want the panic of s[0]", err)
		}
	})
	check.Bubble(t, "f is nil", func(t *testing.T) {
		_, err := streamDrain(t, tick.Stream[int, int](t.Context(), 1, "s", streamInts(1), nil))
		if p, ok := errors.AsType[*tick.PanicError](err); !ok || p.Task != "s[0]" {
			t.Fatalf("got error %v, want the panic of s[0]", err)
		}
	})
}
