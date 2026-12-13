package tickotel_test

import (
	"context"
	"fmt"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/tickotel"
	"go.opentelemetry.io/otel"
)

func ExampleNewHook() {
	square := func(_ context.Context, n int) (int, error) {
		return n * n, nil
	}

	traces, metrics := otel.GetTracerProvider(), otel.GetMeterProvider()
	hook, err := tickotel.NewHook(traces, metrics)
	if err != nil {
		fmt.Println(err)
		return
	}
	ctx := tick.WithHook(context.Background(), hook)

	// This sends three spans with the name square.
	squares, err := tick.Map(ctx, 2, "square", []int{1, 2, 3}, square)

	fmt.Println(squares, err)
	// Output: [1 4 9] <nil>
}
