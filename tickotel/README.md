# tickotel

Package `tickotel` sends the tasks of tick to [OpenTelemetry](https://opentelemetry.io).

## Why you need it

Without it, you see only the end of a request. With it, each task is a span in your trace, so you see which task was slow or failed. You also get metrics for each task name.

It is a separate module, so that tick itself has no dependencies.

## When to use it

Use it if your program already sends traces or metrics to OpenTelemetry. For another system, write a `tick.Hook` yourself: it is a struct with three optional functions.

## Example

```go
hook, err := tickotel.NewHook(otel.GetTracerProvider(), otel.GetMeterProvider())
if err != nil {
	fmt.Println(err)
	return
}
ctx := tick.WithHook(context.Background(), hook)
```

Use `ctx` for `tick.Run` and all other parts. Nested work gets the hook from the context. Set it once, when the program starts.

## What it sends

| Name | Kind | Attributes |
|---|---|---|
| The name of the task | Span | `tick.outcome` |
| `tick.task.duration` | Histogram, in seconds | `tick.task`, `tick.outcome` |
| `tick.task.active` | Number of tasks that run now | `tick.task` |

`tick.outcome` is `ok`, `error`, `panic` or `canceled`.

A panic that nobody might see is added to the span and written to the log.

## Rule

**Use a fixed set of task names.** Each name becomes a value of a metric. A name with an ID in it, such as `load-user-42`, creates a new time series for each user.

## Read next

`go doc -all github.com/leonardomso/tick/tickotel`: the exact behavior.
