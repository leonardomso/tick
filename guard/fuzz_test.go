package guard_test

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/guard"
	"github.com/leonardomso/tick/internal/check"
)

// Each fuzz test reads a random program, runs it with the fake clock, and
// compares the result with a simple reference that has no goroutines.

// program gives the choices of a random program. After its end all are 0.
type program []byte

func (p *program) next() int {
	if len(*p) == 0 {
		return 0
	}
	b := (*p)[0]
	*p = (*p)[1:]
	return int(b)
}

// number returns a number from 1 to most. It is often small or close to most.
func (p *program) number(most int64) int64 {
	kind := p.next()
	var b [8]byte
	for i := range kind % 9 {
		b[i] = byte(p.next())
	}
	n := int64(binary.LittleEndian.Uint64(b[:]) >> 1)
	if kind >= 200 {
		return max(1, most-n%1000)
	}
	return 1 + n%most
}

// fuzzBubble runs f with a fake clock.
func fuzzBubble(f *testing.F, seeds []string, run func(t *testing.T, p *program)) {
	f.Helper()
	for _, s := range seeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 300 {
			t.Skip("too long")
		}
		synctest.Test(t, func(t *testing.T) { p := program(data); run(t, &p) })
	})
}

// limiterReference says when callers start, with exact numbers. slot is the
// time of the next slot, multiplied by count.
type limiterReference struct {
	count, per, credit *big.Int
	slot               *big.Int
}

// turn returns the first whole nanosecond in which a caller may start, if ahead
// others start before it.
func (l *limiterReference) turn(ahead int) *big.Int {
	x := new(big.Int).Sub(big.NewInt(int64(ahead)), l.credit)
	x.Mul(x, l.per).Add(x, l.slot)
	return x.Div(x, l.count) // rounds down, also below 0
}

func (l *limiterReference) take(now int64) {
	x := new(big.Int).Mul(big.NewInt(now), l.count)
	if l.slot.Cmp(x) < 0 {
		l.slot = x
	}
	l.slot = new(big.Int).Add(l.slot, l.per)
}

// limiterCaller is a caller of Wait, in the program and in the reference.
type limiterCaller struct {
	cancel context.CancelFunc
	got    atomic.Int64 // when it started, or one of the values below
	want   int64
}

const (
	limiterWaits    = -1
	limiterRefused  = -2
	limiterCanceled = -3
)

func FuzzRateLimiter(f *testing.F) {
	seeds := []string{
		"", "\x01\x02\x01\x09\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00", "\x00\xff\x00\x01\x02\x00\x00\x00\x00\x00\x00",
		"\x01\x03\x01\x0a\x01\x02\x00\x00\x00\x00\x01\x00\x04\x02\x05\x00\x01\x03\x01\x00\x04\x00\x01\x05\x00\x02",
		"\x00\xc8\x00\x00\x01\x06\x01\x00\x00\x00\x00\x00\x00\x00", // a burst that is longer than the clock
		"\xff\xff\x00\x00\x00\x00\x00\x00", "\x01\x02\x01\x05\x01\x01\x00\x00\x00\x00\x00\x03\x00\x03\x00\x03\x00\x04\x07\x04\x07",
	}
	fuzzBubble(f, seeds, func(t *testing.T, p *program) {
		const end = int64(250 * 365 * 24 * time.Hour) // the clock of Go ends after 292 years
		count, per, burst := p.number(math.MaxInt), p.number(math.MaxInt64), p.number(math.MaxInt)
		if p.next()%2 == 0 { // more often small, so that callers wait
			count, per, burst = 1+count%5, 1+per%20, 1+burst%4
		}
		r := guard.NewRateLimiterForTest(guard.RatePolicy{Count: int(count), Per: time.Duration(per), Burst: int(burst)})
		ref := &limiterReference{big.NewInt(count), big.NewInt(per), big.NewInt(burst - 1), new(big.Int)}
		origin := time.Now()
		now := func() int64 { return int64(time.Since(origin)) }
		var all, queue []*limiterCaller
		var starts []int64
		var wg sync.WaitGroup

		// advance moves the reference to the time to.
		advance := func(to int64) {
			for len(queue) > 0 {
				at := ref.turn(0)
				if at.Cmp(big.NewInt(to)) > 0 {
					return
				}
				// A caller that waits starts exactly at its turn.
				queue[0].want = at.Int64()
				ref.take(at.Int64())
				starts = append(starts, at.Int64())
				queue = queue[1:]
			}
		}
		arrive := func(deadline int64) {
			c := &limiterCaller{want: limiterWaits}
			c.got.Store(limiterWaits)
			ctx, cancel := context.WithCancel(context.Background())
			at := now()
			if deadline > 0 {
				ctx, cancel = context.WithDeadline(context.Background(), origin.Add(time.Duration(at+deadline)))
			}
			c.cancel = cancel
			all = append(all, c)
			switch turn := ref.turn(len(queue)); {
			case len(queue) == 0 && turn.Cmp(big.NewInt(at)) <= 0:
				c.want = at
				ref.take(at)
				starts = append(starts, at)
			case deadline > 0 && turn.Cmp(big.NewInt(at+deadline)) >= 0:
				c.want = limiterRefused
			default:
				queue = append(queue, c)
			}
			wg.Go(func() {
				err := r.Wait(ctx)
				switch {
				case err == nil:
					c.got.Store(now())
				case !errors.Is(err, tick.ErrNotStarted):
					t.Errorf("the error is %v", err)
				case errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil:
					c.got.Store(limiterRefused)
				default:
					c.got.Store(limiterCanceled)
				}
			})
			synctest.Wait()
		}

		for len(*p) > 0 && len(all) < 100 {
			switch p.next() % 6 {
			case 0, 1:
				arrive(0)
			case 2:
				deadline := 1 + p.number(math.MaxInt64/4)%(4*min(per, math.MaxInt64/16)+1)
				arrive(min(deadline, math.MaxInt64-1-now()))
			case 3:
				if len(queue) > 0 {
					i := p.next() % len(queue)
					c := queue[i]
					queue = slices.Delete(queue, i, i+1)
					c.want = limiterCanceled
					c.cancel()
					synctest.Wait()
				}
			case 4, 5:
				d := int64(1 + p.next()%30)
				if p.next()%4 == 0 {
					d = p.number(end)
				}
				if d < end-now() {
					time.Sleep(time.Duration(d))
					synctest.Wait()
					advance(now())
				}
			}
		}
		for _, c := range queue {
			c.want = limiterCanceled
		}
		for i, c := range all {
			if c.want == limiterCanceled || c.want == limiterWaits {
				c.cancel()
			}
			synctest.Wait()
			if got := c.got.Load(); got != c.want {
				t.Fatalf("%d in %dns, burst %d: caller %d got %d, want %d", count, per, burst, i, got, c.want)
			}
			c.cancel()
		}
		wg.Wait()
		rateHolds(t, count, per, burst, starts)
	})
}

// rateHolds checks each window between two starts. It does not use the
// reference: a window of length d has at most burst + d*count/per starts.
func rateHolds(t *testing.T, count, per, burst int64, starts []int64) {
	t.Helper()
	for i := range starts {
		for j := i + 1; j < len(starts); j++ {
			if starts[j] < starts[i] {
				t.Fatalf("start %d is at %d, after start %d at %d", j, starts[j], i, starts[i])
			}
			// The times are rounded down, so the window can be 1ns longer.
			extra := new(big.Int).Mul(big.NewInt(int64(j-i+1)-burst), big.NewInt(per))
			room := new(big.Int).Mul(big.NewInt(starts[j]-starts[i]+1), big.NewInt(count))
			if extra.Cmp(room) >= 0 {
				t.Fatalf("%d in %dns, burst %d: %d starts from %d to %d", count, per, burst, j-i+1, starts[i], starts[j])
			}
		}
	}
}

// breakerCall is a call that runs in the reference of the breaker.
type breakerCall struct {
	period *int // the state in which it started
	result chan func(context.Context) (int, error)
	cancel context.CancelFunc
}

func FuzzBreaker(f *testing.F) {
	errPolite := errors.New("not found")
	seeds := []string{
		"", "\x00\x00\x00\x01\x00\x02\x05\x00\x00", "\x01\x05\x00\x00\x00\x01\x00\x01\x01\x00\x01\x02\x05\x00\x01\x00\x00",
		"\x00\x03\x00\x00\x00\x01\x00\x01\x02\x03\x00\x01\x01\x02\x00\x01\x01\x03\x02\x09\x00\x00\x01\x00\x04",
	}
	fuzzBubble(f, seeds, func(t *testing.T, p *program) {
		failures, cooldown := 1+p.next()%4, time.Duration(1+p.next()%10)*time.Microsecond
		b := guard.NewBreaker(guard.BreakerPolicy{
			Failures: failures, Cooldown: cooldown,
			FailIf: func(err error) bool { return !errors.Is(err, errPolite) },
		})
		// The reference: each change of the state makes a new period, and only
		// the results of the calls of this period count.
		const closed, open, trial = "closed", "open", "trial"
		state, row, period := closed, 0, new(int)
		var until time.Time
		change := func(to string) { state, row, period = to, 0, new(int) }

		var running []*breakerCall
		var wg sync.WaitGroup
		for len(*p) > 0 {
			switch p.next() % 4 {
			case 0, 3: // a call arrives
				runs := state == closed
				if state == open && !time.Now().Before(until) {
					change(trial)
					runs = true
				}
				ctx, cancel := context.WithCancel(context.Background())
				c := &breakerCall{period: period, result: make(chan func(context.Context) (int, error)), cancel: cancel}
				var ran atomic.Bool
				var err error
				wg.Go(func() {
					defer cancel()
					defer func() { _ = recover() }()
					_, err = b.Wrap(func(ctx context.Context) (int, error) { ran.Store(true); return (<-c.result)(ctx) })(ctx)
				})
				synctest.Wait()
				if ran.Load() != runs {
					t.Fatalf("the call ran: %v, want %v, while %s", ran.Load(), runs, state)
				}
				if runs {
					running = append(running, c)
				} else if !errors.Is(err, guard.ErrBreakerOpen) || !errors.Is(err, tick.ErrNotStarted) {
					t.Fatalf("a refused call got %v", err)
				}
			case 1: // a call ends
				if len(running) == 0 {
					continue
				}
				i, how := p.next()%len(running), p.next()%8
				c := running[i]
				running = slices.Delete(running, i, i+1)
				outcome := "failed"
				end := check.Failure(check.ErrBoom)
				switch how {
				case 0, 1:
					end, outcome = check.Value(1), "succeeded"
				case 2:
					end, outcome = check.Failure(errPolite), "succeeded"
				case 3:
					end, outcome = check.Failure(fmt.Errorf("x: %w", tick.ErrNotStarted)), "ignored"
				case 4:
					c.cancel()
					end, outcome = check.UntilCanceled, "ignored"
				case 5:
					end = check.Panicking("p")
				case 6:
					end = func(context.Context) (int, error) { runtime.Goexit(); return 1, nil }
				}
				c.result <- end
				synctest.Wait()
				if c.period != period {
					continue
				}
				switch {
				case state == closed && outcome == "succeeded":
					row = 0
				case state == closed && outcome == "failed":
					if row++; row == failures {
						change(open)
						until = time.Now().Add(cooldown)
					}
				case state == trial && outcome == "succeeded":
					change(closed)
				case state == trial:
					change(open)
					if outcome == "failed" {
						until = time.Now().Add(cooldown)
					}
				}
			case 2: // time passes
				time.Sleep(time.Duration(p.next()%12) * time.Microsecond)
			}
		}
		for _, c := range running {
			c.result <- check.Value(1)
		}
		wg.Wait()
	})
}

// hedgeCopy is what one copy does in FuzzHedge.
type hedgeCopy struct {
	lasts time.Duration
	how   string
	deaf  bool // ignores the context
}

func FuzzHedge(f *testing.F) {
	seeds := []string{
		"", "\x02\x01\x05\x00\x02\x04\x01", "\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c\x0d",
		"\x03\x01\x09\x04\x02\x03\x09\x05\x01\x01\x05", "\x03\x00\x09\x01\x0a\x02\x0b\x02\x01\x03\x20\x05",
	}
	fuzzBubble(f, seeds, func(t *testing.T, p *program) {
		// Each copy ends, and the caller cancels, at a moment of its own.
		const unit = 1000
		attempts, delay := 1+p.next()%5, time.Duration(1+p.next()%5)*unit
		cancelAt := time.Duration(math.MaxInt64)
		if c := p.next(); c%2 == 1 {
			cancelAt = time.Duration(c/2%30)*unit + 500
		}
		copies := make([]hedgeCopy, attempts)
		for i := range copies {
			c := p.next()
			copies[i] = hedgeCopy{
				lasts: time.Duration(c%16)*unit + time.Duration(i) + 1, deaf: c >= 128,
				how: []string{"ok", "fail", "fail", "panic", "ok", "goexit"}[p.next()%6],
			}
		}

		// The reference goes through the events in the order of their times.
		type event struct {
			at   time.Duration
			copy int
		}
		over, winner, fatal := cancelAt, -1, -1
		var events []event
		began := 0
		for now := time.Duration(0); now < over; {
			// The next event is the start of a copy, or the end of one.
			next := event{at: cancelAt, copy: -1}
			if began < attempts {
				next = event{min(next.at, time.Duration(began)*delay), -1}
			}
			for _, e := range events {
				if e.at > now && e.at < next.at {
					next = e
				}
			}
			now = next.at
			switch {
			case now == cancelAt:
			case next.copy < 0:
				events = append(events, event{now + copies[began].lasts, began})
				began++
			default:
				left := slices.ContainsFunc(events, func(e event) bool { return e.at > now })
				switch how := copies[next.copy].how; {
				case how == "ok":
					winner, over = next.copy, now
				case how == "panic":
					fatal, over = next.copy, now
				case !left, how == "goexit" && next.copy == 0:
					over = now
				}
			}
		}
		// A deaf copy makes Hedge return later, and then it can also panic.
		end, panics := over, 0
		for i, e := range events {
			c := copies[i]
			if e.at > over && c.deaf {
				end = max(end, e.at)
			}
			if c.how == "panic" && (e.at <= over || c.deaf) {
				panics++
			}
		}
		exits := copies[0].how == "goexit" && (copies[0].lasts <= over || copies[0].deaf)

		var calls, running atomic.Int32
		var r check.Reports
		ctx, cancel := context.WithCancel(tick.WithHook(context.Background(), r.Hook()))
		defer cancel()
		if cancelAt != math.MaxInt64 {
			timer := time.AfterFunc(cancelAt, cancel)
			defer timer.Stop()
		}
		start := time.Now()
		e := callAlone(ctx, guard.Hedge(delay, attempts, func(ctx context.Context) (int, error) {
			i := int(calls.Add(1)) - 1
			running.Add(1)
			defer running.Add(-1)
			done := ctx.Done()
			if copies[i].deaf {
				done = nil
			}
			select {
			case <-time.After(copies[i].lasts):
			case <-done:
				return 0, ctx.Err()
			}
			switch copies[i].how {
			case "ok":
				return i, nil
			case "panic":
				panic(i)
			case "goexit":
				runtime.Goexit()
			}
			return 0, check.ErrBoom
		}))

		what := fmt.Sprintf("delay %v, cancel at %v, copies %+v: got %+v", delay, cancelAt, copies, e)
		if running.Load() != 0 {
			t.Fatalf("%s: %d copies still run", what, running.Load())
		}
		if int(calls.Load()) != began || time.Since(start) != end {
			t.Fatalf("%s: %d calls in %v, want %d in %v", what, calls.Load(), time.Since(start), began, end)
		}
		if e.goexit != exits || e.panicked != nil {
			t.Fatalf("%s: want Goexit %v", what, exits)
		}
		found, _ := errors.AsType[*tick.PanicError](e.err)
		if n := r.Count(); (found != nil && n != panics-1) || (found == nil && n != panics) {
			t.Fatalf("%s: %d reports of %d panics", what, n, panics)
		}
		switch {
		case exits:
		case winner >= 0:
			if e.err != nil || e.val != winner {
				t.Fatalf("%s: want copy %d", what, winner)
			}
		case fatal >= 0:
			if found == nil || found.Value != fatal || found.Task != fmt.Sprintf("Hedge[%d]", fatal) {
				t.Fatalf("%s: want the panic of copy %d", what, fatal)
			}
		case over == cancelAt && panics == 0 && !slices.ContainsFunc(copies[:began], func(c hedgeCopy) bool { return c.deaf }):
			check.Is(t, e.err, ctx.Err())
			check.NotIs(t, e.err, tick.ErrNotStarted)
		case over != cancelAt:
			check.NotIs(t, e.err, tick.ErrNotStarted)
			if e.err == nil {
				t.Fatalf("%s: want an error", what)
			}
		}
	})
}

func FuzzRetry(f *testing.F) {
	seeds := []string{
		"", "\x05\x03\x09\x00\x01\x01\x01\x01\x00", "\x03\x02\x00\x01\x09\x02\x02\x01",
		"\x09\x08\xff\xff\xff\xff\xff\xff\xff\xff\x01\x05\x01\x01\x01\x01\x01",
	}
	fuzzBubble(f, seeds, func(t *testing.T, p *program) {
		const year = 365 * 24 * time.Hour
		attempts := 1 + p.next()%12
		b := tick.Backoff{Min: time.Duration(p.number(math.MaxInt64)), Max: time.Duration(p.number(math.MaxInt64))}
		switch p.next() % 4 {
		case 0:
			b.Min = -b.Min
		case 1:
			b.Max = -b.Max
		case 2:
			b.Min %= time.Hour
		}
		b.Min = max(b.Min, time.Microsecond) // Retry refuses less
		if b.Max > 0 {
			b.Max = max(b.Max, time.Microsecond)
		}
		deadline := time.Duration(p.number(int64(100 * year)))
		script := make([]int, attempts)
		for i := range script {
			script[i] = p.next() % 8
		}
		ctx, cancel := context.WithTimeout(context.Background(), deadline)
		defer cancel()
		errFinal := errors.New("final")
		start := time.Now()
		var times []time.Duration
		ran := false
		e := callAlone(ctx, guard.Retry(guard.RetryPolicy{
			Attempts: attempts, Backoff: b, RetryIf: func(err error) bool { return !errors.Is(err, errFinal) },
		}, func(context.Context) (int, error) {
			i := len(times)
			times = append(times, time.Since(start))
			ran = ran || script[i] != 4
			switch script[i] {
			case 0:
				return i + 1, nil
			case 1:
				return 0, errFinal
			case 2:
				return 0, &tick.PanicError{Task: "inner", Value: i}
			case 3:
				panic(i)
			case 4:
				return 0, tick.ErrNotStarted
			}
			return 0, check.ErrBoom
		}))
		last := len(times) - 1
		if last < 0 || len(times) > attempts {
			t.Fatalf("%d calls, want 1 to %d", len(times), attempts)
		}
		for i := range last {
			// The wait doubles from Min to Max, and up to half of it is random.
			want := new(big.Int).Lsh(big.NewInt(int64(max(b.Min, 0))), uint(i))
			most := big.NewInt(math.MaxInt64)
			if b.Max > 0 {
				most = big.NewInt(int64(b.Max))
			}
			if want.Cmp(most) > 0 {
				want = most
			}
			d := times[i+1] - times[i]
			if d > time.Duration(want.Int64()) || d < time.Duration(want.Int64()/2) {
				t.Fatalf("%+v: wait %d was %d, want half of %d up to it", b, i, d, want)
			}
			if script[i] <= 3 {
				t.Fatalf("called again after %d", script[i])
			}
		}
		if times[last] > deadline {
			t.Fatalf("called at %v, after the deadline %v", times[last], deadline)
		}
		switch script[last] {
		case 0:
			if e.err != nil || e.val != last+1 {
				t.Fatalf("got %+v", e)
			}
			return
		case 1:
			check.Is(t, e.err, errFinal)
		case 2:
			if found, ok := errors.AsType[*tick.PanicError](e.err); !ok || found.Value != last {
				t.Fatalf("got %+v", e)
			}
		case 3:
			if e.panicked != last {
				t.Fatalf("got %+v", e)
			}
			return
		default:
			if len(times) < attempts {
				check.Is(t, e.err, context.DeadlineExceeded)
				if time.Since(start) != deadline {
					t.Fatalf("stopped at %v, want %v", time.Since(start), deadline)
				}
			}
		}
		if errors.Is(e.err, tick.ErrNotStarted) == ran {
			t.Fatalf("a call ran: %v, but the error is %v", ran, e.err)
		}
	})
}

func FuzzStack(f *testing.F) {
	seeds := []string{
		"", "\x05\x04\x03\x02\x01\x00\x01\x02\x03\x04\x05", "\x03\x02\x02\x02\x05\x02\x04\x07\x03\x01\x09",
		"\x04\x03\x04\x02\x01\x07\x06\x05\x04\x03\x02\x01\x00",
	}
	fuzzBubble(f, seeds, func(t *testing.T, p *program) {
		w := wrappers()
		var calls, running, panics atomic.Int32
		var mu sync.Mutex
		task := func(ctx context.Context) (int, error) {
			mu.Lock()
			how, lasts := p.next(), time.Duration(p.next())*50*time.Millisecond
			mu.Unlock()
			calls.Add(1)
			running.Add(1)
			defer running.Add(-1)
			done := ctx.Done()
			if how >= 200 { // ignores the context
				done = nil
			}
			select {
			case <-time.After(lasts):
			case <-done:
				return 0, ctx.Err()
			}
			switch how % 8 {
			case 0, 1, 2:
				return 7, nil
			case 3:
				panics.Add(1)
				panic("p")
			case 4:
				runtime.Goexit()
			}
			return 0, check.ErrBoom
		}
		layers := 1 + p.next()%6
		name := make([]string, 0, layers)
		for range layers {
			i := p.next() % len(w)
			task = w[i].wrap(task)
			name = append(name, w[i].name)
		}
		for range 1 + p.next()%4 {
			var r check.Reports
			cause := errors.New("cause")
			ctx, cancel := context.WithCancelCause(tick.WithHook(context.Background(), r.Hook()))
			end := time.Duration(p.next()) * 100 * time.Millisecond
			timer := time.AfterFunc(end, func() { cancel(cause) })
			calls.Store(0)
			panics.Store(0)
			start := time.Now()
			e := callAlone(ctx, task)
			if running.Load() != 0 {
				t.Fatalf("%v: %d copies still run", name, running.Load())
			}
			// A task takes at most 12.75s, and no wrapper waits after the cancel.
			if d := time.Since(start); d > end+13*time.Second {
				t.Fatalf("%v: took %v, and the cancel was at %v", name, d, end)
			}
			keepsContract(ctx, t, e, int(calls.Load()))
			// Each panic comes out once: to the caller, or to the hook.
			seen := r.Count()
			if _, ok := errors.AsType[*tick.PanicError](e.err); ok || e.panicked != nil {
				seen++
			}
			if seen != int(panics.Load()) {
				t.Fatalf("%v: %d panics, and %d of them came out: %+v", name, panics.Load(), seen, e)
			}
			if e.err == nil && e.panicked == nil && !e.goexit && e.val != 7 {
				t.Fatalf("%v: got %+v", name, e)
			}
			timer.Stop()
			cancel(nil)
		}
	})
}
