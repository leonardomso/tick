package tickotel_test

import (
	"context"
	"errors"
	"testing"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/tickotel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestHook(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	reader := metric.NewManualReader()
	hook, err := tickotel.NewHook(
		trace.NewTracerProvider(trace.WithSpanProcessor(spans)),
		metric.NewMeterProvider(metric.WithReader(reader)),
	)
	if err != nil {
		t.Fatal(err)
	}

	_, _ = tick.RunAll(tick.WithHook(t.Context(), hook), 1, func(_ context.Context, g *tick.Group) (int, error) {
		g.Go("ok", func(ctx context.Context) (int, error) {
			return tick.Run(ctx, 1, func(_ context.Context, g *tick.Group) (int, error) {
				return g.Go("child", func(context.Context) (int, error) { return 1, nil }).Wait()
			})
		})
		g.Go("bad", func(context.Context) (int, error) { return 0, errors.New("boom") })
		g.Go("panic", func(context.Context) (int, error) { panic("p") })
		return 0, nil
	})

	want := map[string]codes.Code{"ok": codes.Unset, "child": codes.Unset, "bad": codes.Error, "panic": codes.Error}
	ended := map[string]trace.ReadOnlySpan{}
	for _, s := range spans.Ended() {
		ended[s.Name()] = s
		if got := s.Status().Code; got != want[s.Name()] {
			t.Errorf("span %q has status %v", s.Name(), got)
		}
	}
	if len(ended) != len(want) {
		t.Fatalf("got %d spans, want %d", len(ended), len(want))
	}
	if ended["child"].Parent().SpanID() != ended["ok"].SpanContext().SpanID() {
		t.Error("the nested task is not a child span")
	}

	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	outcomes := map[string]string{}
	for _, m := range data.ScopeMetrics[0].Metrics {
		switch d := m.Data.(type) {
		case metricdata.Histogram[float64]:
			for _, p := range d.DataPoints {
				name, _ := p.Attributes.Value(attribute.Key("tick.task"))
				outcome, _ := p.Attributes.Value(attribute.Key("tick.outcome"))
				outcomes[name.AsString()] = outcome.AsString()
			}
		case metricdata.Sum[int64]:
			for _, p := range d.DataPoints {
				if p.Value != 0 {
					t.Errorf("%d tasks still active", p.Value)
				}
			}
		}
	}
	for name, outcome := range map[string]string{"ok": "ok", "child": "ok", "bad": "error", "panic": "panic"} {
		if outcomes[name] != outcome {
			t.Errorf("task %q has outcome %q, want %q", name, outcomes[name], outcome)
		}
	}
}
