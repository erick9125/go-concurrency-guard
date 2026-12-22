package main

import (
	"context"
	"fmt"
	"time"

	guard "github.com/erick9125/go-concurrency-guard"
)

func main() {
	pool := guard.NewPool[int, int](
		guard.WithWorkers(2),
		guard.WithQueueSize(4),
	)

	for i := 1; i <= 4; i++ {
		_, err := pool.Submit(context.Background(), i, func(ctx context.Context, value int) (int, error) {
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			case <-time.After(40 * time.Millisecond):
				return value * 2, nil
			}
		})
		if err != nil {
			fmt.Println("submit:", err)
			return
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := pool.Shutdown(ctx); err != nil {
		fmt.Println("shutdown:", err)
		return
	}

	stats := pool.Stats()
	fmt.Printf("drained submitted=%d succeeded=%d\n", stats.Submitted, stats.Succeeded)
}
