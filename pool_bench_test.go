package guard

import (
	"context"
	"testing"
)

func BenchmarkPoolRun(b *testing.B) {
	pool := NewPool[int, int](WithWorkers(8), WithQueueSize(128))
	defer func() {
		_ = pool.Shutdown(context.Background())
	}()

	jobs := make([]int, 256)
	for i := range jobs {
		jobs[i] = i
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		results := pool.Run(context.Background(), jobs, func(ctx context.Context, value int) (int, error) {
			return value * 2, nil
		})
		if len(results) != len(jobs) {
			b.Fatalf("got %d results", len(results))
		}
	}
}

func BenchmarkSequential(b *testing.B) {
	jobs := make([]int, 256)
	for i := range jobs {
		jobs[i] = i
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, value := range jobs {
			_ = value * 2
		}
	}
}
