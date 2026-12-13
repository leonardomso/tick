# tickotel

Package `tickotel` sends the tasks of tick to [OpenTelemetry](https://opentelemetry.io).

```sh
go get github.com/leonardomso/tick/tickotel
```

## Why you need it

A request needed 3 seconds. It started twelve tasks, and you do not know which one was slow. Your trace shows only the request.

With `tickotel`, each task is a span in your trace. So you see at once which task was slow, failed or panicked. You also get metrics for each task name.

It is a separate module, so that tick itself has no dependencies.

## When to use it

Use it if your program already sends traces or metrics to OpenTelemetry. For another system, write a [`tick.Hook`](../README.md#see-each-task) yourself.

## Example

```go
traces, metrics := otel.GetTracerProvider(), otel.GetMeterProvider()
hook, err := tickotel.NewHook(traces, metrics)
if err != nil {
	fmt.Println(err)
	return
}
ctx := tick.WithHook(context.Background(), hook)
```

`NewHook` fails only if your meter provider cannot create a metric.

Use `ctx` for `tick.Run` and all other parts. Nested work gets the hook from the context. Set it once, when the program starts.

Reference: [`tickotel.NewHook`](https://pkg.go.dev/github.com/leonardomso/tick/tickotel#NewHook), [`tick.WithHook`](https://pkg.go.dev/github.com/leonardomso/tick#WithHook)

## What it sends

| Name | Kind | Attributes |
|---|---|---|
| The name of the task | Span | `tick.outcome` |
| `tick.task.duration` | Histogram, in seconds | `tick.task`, `tick.outcome` |
| `tick.task.active` | Number of tasks that run now | `tick.task` |

| `tick.outcome` | The task |
|---|---|
| `ok` | Returned no error |
| `error` | Returned an error. The span has it, and its status is an error |
| `panic` | Panicked. The span also has the stack, in `exception.stacktrace` |
| `canceled` | Was cut, because its context ended |

A task that never started has no span and is in no metric.

A panic that nobody might see is added to the span of the context and written to the log. A [stuck task](../docs/guide.md#find-each-stuck-task) is only written to the log.

## Rule

**Use a fixed set of task names.** Each name becomes a value of a metric. A name with an ID in it, such as `load-user-42`, creates a new time series for each user.

## Read next

- [Reference](https://pkg.go.dev/github.com/leonardomso/tick/tickotel): the exact behavior.
- [Guide](../docs/guide.md): how the parts of tick work together.
