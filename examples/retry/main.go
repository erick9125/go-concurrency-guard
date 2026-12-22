package main

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	guard "github.com/erick9125/go-concurrency-guard"
)

func main() {
	pool := guard.NewPool[string, string](
		guard.WithWorkers(2),
		guard.WithQueueSize(4),
		guard.WithJobTimeout(200*time.Millisecond),
		guard.WithRetry(guard.ExponentialBackoff{
			MaxAttempts:  3,
			InitialDelay: 20 * time.Millisecond,
			MaxDelay:     80 * time.Millisecond,
			Jitter:       0.2,
		}),
	)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = pool.Shutdown(ctx)
	}()

	var calls atomic.Int32
	results := pool.Run(context.Background(), []string{"invoice-19"}, func(ctx context.Context, value string) (string, error) {
		n := calls.Add(1)
		if n < 3 {
			return "", errors.New("temporary upstream error")
		}
		return "paid:" + value, nil
	})

	result := results[0]
	fmt.Printf("value=%s attempts=%d err=%v\n", result.Value, result.Attempts, result.Err)
}
