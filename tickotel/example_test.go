package tickotel_test

import (
	"context"
	"fmt"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/tickotel"
	"go.opentelemetry.io/otel"
)

func ExampleNewHook() {
	hook, err := tickotel.NewHook(otel.GetTracerProvider(), otel.GetMeterProvider())
	if err != nil {
		fmt.Println(err)
		return
	}
	ctx := tick.WithHook(context.Background(), hook)

	square := func(_ context.Context, n int) (int, error) { return n * n, nil }
	fmt.Println(tick.Map(ctx, 2, "square", []int{1, 2, 3}, square)) // three spans with the name square
	// Output: [1 4 9] <nil>
}
