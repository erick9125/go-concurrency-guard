package tests

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	guard "github.com/erick9125/go-concurrency-guard"
)

func TestThousandJobsStayWithinWorkerLimit(t *testing.T) {
	const (
		workers = 8
		total   = 1000
	)

	pool := guard.NewPool[int, int](
		guard.WithWorkers(workers),
		guard.WithQueueSize(100),
		guard.WithRetry(guard.ExponentialBackoff{
			MaxAttempts:  3,
			InitialDelay: time.Millisecond,
			MaxDelay:     4 * time.Millisecond,
			Jitter:       0.2,
		}),
		guard.WithJobTimeout(time.Second),
	)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := pool.Shutdown(ctx); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	}()

	var current atomic.Int32
	var peak atomic.Int32
	jobs := make([]int, total)
	for i := range jobs {
		jobs[i] = i
	}

	results := pool.Run(context.Background(), jobs, func(ctx context.Context, value int) (int, error) {
		n := current.Add(1)
		for {
			old := peak.Load()
			if n <= old || peak.CompareAndSwap(old, n) {
				break
			}
		}
		defer current.Add(-1)

		if value%17 == 0 && value > 0 {
			return 0, errFlaky
		}
		return value * 2, nil
	})

	if peak.Load() > workers {
		t.Fatalf("peak concurrency %d exceeded %d workers", peak.Load(), workers)
	}

	failed := 0
	for i, result := range results {
		if result.Index != i {
			t.Fatalf("result %d has index %d", i, result.Index)
		}
		if result.Err != nil {
			failed++
			if result.Attempts != 3 {
				t.Fatalf("job %d attempts = %d, want 3", i, result.Attempts)
			}
			continue
		}
		if result.Value != jobs[i]*2 {
			t.Fatalf("job %d value = %d, want %d", i, result.Value, jobs[i]*2)
		}
	}
	if failed == 0 {
		t.Fatal("expected retried failures for multiples of 17")
	}
}

type flakyError struct{}

func (flakyError) Error() string { return "flaky job" }

var errFlaky = flakyError{}
