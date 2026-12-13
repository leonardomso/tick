package tickotel_test

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/pool"
	"github.com/leonardomso/tick/tickotel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type countLog struct {
	slog.Handler

	n atomic.Int64
}

func (*countLog) Enabled(context.Context, slog.Level) bool { return true }
func (l *countLog) Handle(_ context.Context, r slog.Record) error { //nolint:gocritic // slog.Handler asks for it
	if r.Message == "tick: task panicked" {
		l.n.Add(1)
	}
	return nil
}

func hasEvent(s trace.ReadOnlySpan, name string) bool {
	for _, e := range s.Events() {
		if e.Name == name {
			return true
		}
	}
	return false
}

func attr(s trace.ReadOnlySpan, key string) (string, bool) {
	for _, a := range s.Attributes() {
		if string(a.Key) == key {
			return a.Value.AsString(), true
		}
	}
	return "", false
}

func TestHookDetails(t *testing.T) {
	logs := &countLog{Handler: slog.DiscardHandler}
	old := slog.Default()
	slog.SetDefault(slog.New(logs))
	t.Cleanup(func() { slog.SetDefault(old) })

	spans := tracetest.NewSpanRecorder()
	reader := metric.NewManualReader()
	tp := trace.NewTracerProvider(trace.WithSpanProcessor(spans))
	hook, err := tickotel.NewHook(tp, metric.NewMeterProvider(metric.WithReader(reader)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, request := tp.Tracer("test").Start(tick.WithHook(t.Context(), hook), "request")

	cctx, cancel := context.WithCancel(ctx)
	_, _ = tick.RunAll(cctx, 3, func(_ context.Context, g *tick.Group) (int, error) {
		g.Go("canceled", func(ctx context.Context) (int, error) { cancel(); <-ctx.Done(); return 0, ctx.Err() })
		return 0, nil
	})
	_, _ = tick.RunAll(ctx, 3, func(_ context.Context, g *tick.Group) (int, error) {
		g.Go("slow", func(context.Context) (int, error) { time.Sleep(30 * time.Millisecond); return 1, nil })
		g.Go("bad", func(context.Context) (int, error) { return 0, errors.New("boom") })
		return 0, nil
	})
	jobs := pool.New("job", pool.Policy{Workers: 1, Queue: 1})
	_, err = jobs.Go(ctx, func(context.Context) (int, error) { panic("p") }).Wait()
	if err == nil {
		t.Fatal("no error")
	}
	if err := jobs.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	request.End()

	ended := map[string]trace.ReadOnlySpan{}
	for _, s := range spans.Ended() {
		ended[s.Name()] = s
	}
	if v, ok := attr(ended["slow"], "tick.outcome"); !ok || v != "ok" {
		t.Errorf("span of an ok task: outcome %q, %v", v, ok)
	}
	if !hasEvent(ended["bad"], "exception") {
		t.Error("span of a failed task has no exception event")
	}
	if _, ok := attr(ended["job"], "exception.stacktrace"); !ok {
		t.Error("span of a panicked task has no stack")
	}
	if !hasEvent(ended["job"], "exception") {
		t.Error("span of a panicked task has no exception event")
	}
	if !hasEvent(ended["request"], "exception") {
		t.Error("Panicked did not record the panic in the current span")
	}
	if logs.n.Load() == 0 {
		t.Error("Panicked did not log")
	}

	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	outcomes := map[string]string{}
	var slowSum float64
	for _, m := range data.ScopeMetrics[0].Metrics {
		if m.Name != "tick.task.duration" {
			continue
		}
		if m.Unit != "s" {
			t.Errorf("unit %q, want s", m.Unit)
		}
		histogram, ok := m.Data.(metricdata.Histogram[float64])
		if !ok {
			t.Fatalf("the duration is a %T, want a histogram", m.Data)
		}
		for _, p := range histogram.DataPoints {
			name, _ := p.Attributes.Value(attribute.Key("tick.task"))
			outcome, _ := p.Attributes.Value(attribute.Key("tick.outcome"))
			outcomes[name.AsString()] = outcome.AsString()
			if name.AsString() == "slow" {
				slowSum = p.Sum
			}
		}
	}
	if outcomes["canceled"] != "canceled" {
		t.Errorf("a canceled task has outcome %q", outcomes["canceled"])
	}
	if slowSum < 0.02 || slowSum > 5 {
		t.Errorf("a task of 30ms recorded %v seconds", slowSum)
	}
}
