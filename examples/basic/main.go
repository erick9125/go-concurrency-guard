package main

import (
	"context"
	"fmt"
	"time"

	guard "github.com/erick9125/go-concurrency-guard"
)

func main() {
	pool := guard.NewPool[int, int](
		guard.WithWorkers(4),
		guard.WithQueueSize(8),
	)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = pool.Shutdown(ctx)
	}()

	results := pool.Run(
		context.Background(),
		[]int{1, 2, 3, 4, 5},
		func(ctx context.Context, value int) (int, error) {
			return value * 2, nil
		},
	)

	for _, result := range results {
		fmt.Printf("job %d: %d -> %d err=%v\n", result.Index, result.Input, result.Value, result.Err)
	}
}
