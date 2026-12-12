// Package tickotel sends the tasks of tick to OpenTelemetry. It is a separate
// module, so that tick itself has no dependencies.
package tickotel

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/leonardomso/tick"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const scope = "github.com/leonardomso/tick/tickotel"

type startKey struct{}

// NewHook returns a hook for [tick.WithHook]. Each task becomes a span with the
// name of the task, and is counted in these metrics:
//
//   - tick.task.duration: a histogram in seconds, with the attributes tick.task
//     (the name) and tick.outcome (ok, error, panic or canceled)
//   - tick.task.active: the number of tasks that run now, with tick.task
//
// Names of tasks become attribute values, so keep identifiers out of them.
//
// A panic that nobody might see is added to the current span and also logged
// with [slog.Default], as tick does without a hook.
func NewHook(traces trace.TracerProvider, metrics metric.MeterProvider) (*tick.Hook, error) {
	tracer := traces.Tracer(scope)
	meter := metrics.Meter(scope)
	duration, err1 := meter.Float64Histogram("tick.task.duration",
		metric.WithUnit("s"), metric.WithDescription("Duration of tasks"))
	active, err2 := meter.Int64UpDownCounter("tick.task.active",
		metric.WithUnit("{task}"), metric.WithDescription("Tasks that run now"))
	if err := errors.Join(err1, err2); err != nil {
		return nil, err
	}

	return &tick.Hook{
		TaskStart: func(ctx context.Context, task tick.TaskInfo) context.Context {
			ctx, _ = tracer.Start(ctx, task.Name) //nolint:spancheck // TaskEnd ends it
			active.Add(ctx, 1, metric.WithAttributes(attribute.String("tick.task", task.Name)))
			return context.WithValue(ctx, startKey{}, time.Now())
		},
		TaskEnd: func(ctx context.Context, task tick.TaskInfo, err error) {
			name := attribute.String("tick.task", task.Name)
			result := outcome(ctx, err)
			if start, ok := ctx.Value(startKey{}).(time.Time); ok {
				duration.Record(ctx, time.Since(start).Seconds(),
					metric.WithAttributes(name, attribute.String("tick.outcome", result)))
			}
			active.Add(ctx, -1, metric.WithAttributes(name))

			span := trace.SpanFromContext(ctx)
			span.SetAttributes(attribute.String("tick.outcome", result))
			if result == "error" || result == "panic" {
				span.RecordError(err)
				span.SetStatus(codes.Error, err.Error())
			}
			if p, ok := errors.AsType[*tick.PanicError](err); ok {
				span.SetAttributes(attribute.String("exception.stacktrace", string(p.Stack)))
			}
			span.End()
		},
		Panicked: func(ctx context.Context, p *tick.PanicError) {
			trace.SpanFromContext(ctx).RecordError(p)
			slog.ErrorContext(ctx, "tick: task panicked", "task", p.Task, "panic", p.Value, "stack", string(p.Stack))
		},
	}, nil
}

func outcome(ctx context.Context, err error) string {
	if err == nil {
		return "ok"
	}
	if _, ok := errors.AsType[*tick.PanicError](err); ok {
		return "panic"
	}
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return "canceled"
	}
	return "error"
}
