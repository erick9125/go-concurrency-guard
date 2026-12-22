package guard

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunDoublesValues(t *testing.T) {
	pool := NewPool[int, int](WithWorkers(4))
	defer shutdown(t, pool)

	results := pool.Run(context.Background(), []int{1, 2, 3, 4, 5}, func(ctx context.Context, value int) (int, error) {
		return value * 2, nil
	})

	if len(results) != 5 {
		t.Fatalf("len(results) = %d, want 5", len(results))
	}
	for i, result := range results {
		if result.Err != nil {
			t.Fatalf("result %d: %v", i, result.Err)
		}
		if result.Index != i {
			t.Fatalf("result %d index = %d", i, result.Index)
		}
		if result.Value != (i+1)*2 {
			t.Fatalf("result %d value = %d, want %d", i, result.Value, (i+1)*2)
		}
	}
}

func TestNeverExceedsWorkerLimit(t *testing.T) {
	const workers = 4
	pool := NewPool[int, int](WithWorkers(workers), WithQueueSize(8))
	defer shutdown(t, pool)

	var current atomic.Int32
	var peak atomic.Int32

	results := pool.Run(context.Background(), make([]int, 40), func(ctx context.Context, value int) (int, error) {
		n := current.Add(1)
		for {
			old := peak.Load()
			if n <= old || peak.CompareAndSwap(old, n) {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
		current.Add(-1)
		return value, nil
	})

	for i, result := range results {
		if result.Err != nil {
			t.Fatalf("result %d: %v", i, result.Err)
		}
	}
	if peak.Load() > workers {
		t.Fatalf("peak concurrency %d exceeded workers %d", peak.Load(), workers)
	}
	if peak.Load() < 2 {
		t.Fatalf("peak concurrency %d, expected parallel execution", peak.Load())
	}
}

func TestBoundedQueueBlocksUntilSpace(t *testing.T) {
	pool := NewPool[int, int](WithWorkers(1), WithQueueSize(1), WithQueueFullPolicy(BlockOnFull))
	defer shutdown(t, pool)

	started := make(chan struct{})
	release := make(chan struct{})

	first, err := pool.Submit(context.Background(), 1, func(ctx context.Context, value int) (int, error) {
		close(started)
		<-release
		return value, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	<-started

	second, err := pool.Submit(context.Background(), 2, func(ctx context.Context, value int) (int, error) {
		return value, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	blocked := make(chan error, 1)
	go func() {
		_, err := pool.Submit(context.Background(), 3, func(ctx context.Context, value int) (int, error) {
			return value, nil
		})
		blocked <- err
	}()

	select {
	case err := <-blocked:
		t.Fatalf("third submit returned early: %v", err)
	case <-time.After(40 * time.Millisecond):
	}

	close(release)
	if _, err := first.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := second.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-blocked:
		if err != nil {
			t.Fatalf("blocked submit failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked submit did not resume")
	}
}

func TestRejectWhenQueueFull(t *testing.T) {
	pool := NewPool[int, int](
		WithWorkers(1),
		WithQueueSize(1),
		WithQueueFullPolicy(RejectOnFull),
	)
	defer shutdown(t, pool)

	started := make(chan struct{})
	release := make(chan struct{})

	_, err := pool.Submit(context.Background(), 1, func(ctx context.Context, value int) (int, error) {
		close(started)
		<-release
		return value, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	<-started

	_, err = pool.Submit(context.Background(), 2, func(ctx context.Context, value int) (int, error) {
		return value, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	_, err = pool.Submit(context.Background(), 3, func(ctx context.Context, value int) (int, error) {
		return value, nil
	})
	if !errors.Is(err, ErrQueueFull) {
		t.Fatalf("err = %v, want ErrQueueFull", err)
	}

	close(release)
}

func TestCancellationStopsQueuedAndRunningJobs(t *testing.T) {
	pool := NewPool[int, int](WithWorkers(2), WithQueueSize(8))
	defer shutdown(t, pool)

	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	var once sync.Once

	go func() {
		<-started
		cancel()
	}()

	results := pool.Run(ctx, make([]int, 12), func(ctx context.Context, value int) (int, error) {
		once.Do(func() { close(started) })
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(200 * time.Millisecond):
			return value, nil
		}
	})

	cancelled := 0
	for _, result := range results {
		if errors.Is(result.Err, context.Canceled) {
			cancelled++
		}
	}
	if cancelled == 0 {
		t.Fatal("expected cancelled jobs")
	}
}

func TestJobTimeout(t *testing.T) {
	pool := NewPool[int, int](
		WithWorkers(2),
		WithJobTimeout(30*time.Millisecond),
	)
	defer shutdown(t, pool)

	results := pool.Run(context.Background(), []int{1, 2}, func(ctx context.Context, value int) (int, error) {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(200 * time.Millisecond):
			return value, nil
		}
	})

	for i, result := range results {
		if !errors.Is(result.Err, context.DeadlineExceeded) {
			t.Fatalf("result %d err = %v, want deadline exceeded", i, result.Err)
		}
	}
}

func TestRetrySucceedsAfterFailures(t *testing.T) {
	pool := NewPool[int, int](
		WithWorkers(1),
		WithRetry(FixedBackoff{MaxAttempts: 3, Delay: 5 * time.Millisecond}),
	)
	defer shutdown(t, pool)

	var attempts atomic.Int32
	results := pool.Run(context.Background(), []int{9}, func(ctx context.Context, value int) (int, error) {
		n := attempts.Add(1)
		if n < 3 {
			return 0, errors.New("temporary")
		}
		return value, nil
	})

	if results[0].Err != nil {
		t.Fatal(results[0].Err)
	}
	if results[0].Value != 9 {
		t.Fatalf("value = %d, want 9", results[0].Value)
	}
	if results[0].Attempts != 3 {
		t.Fatalf("attempts = %d, want 3", results[0].Attempts)
	}
}

func TestRetryStopsAtMaxAttempts(t *testing.T) {
	pool := NewPool[int, int](
		WithWorkers(1),
		WithRetry(ExponentialBackoff{
			MaxAttempts:  3,
			InitialDelay: 2 * time.Millisecond,
			MaxDelay:     4 * time.Millisecond,
			Multiplier:   2,
		}),
	)
	defer shutdown(t, pool)

	results := pool.Run(context.Background(), []int{1}, func(ctx context.Context, value int) (int, error) {
		return 0, errors.New("always")
	})

	if results[0].Err == nil {
		t.Fatal("expected error")
	}
	if results[0].Attempts != 3 {
		t.Fatalf("attempts = %d, want 3", results[0].Attempts)
	}
}

func TestPanicRecovery(t *testing.T) {
	pool := NewPool[int, int](WithWorkers(2), WithRecoverPanics(true))
	defer shutdown(t, pool)

	results := pool.Run(context.Background(), []int{1, 2}, func(ctx context.Context, value int) (int, error) {
		if value == 1 {
			panic("boom")
		}
		return value * 2, nil
	})

	if !errors.Is(results[0].Err, ErrPanic) {
		t.Fatalf("err = %v, want ErrPanic", results[0].Err)
	}
	if results[1].Err != nil || results[1].Value != 4 {
		t.Fatalf("second job failed: %+v", results[1])
	}

	again := pool.Run(context.Background(), []int{3}, func(ctx context.Context, value int) (int, error) {
		return value, nil
	})
	if again[0].Err != nil || again[0].Value != 3 {
		t.Fatalf("pool unusable after panic: %+v", again[0])
	}
}

func TestGracefulShutdownDrainsJobs(t *testing.T) {
	pool := NewPool[int, int](WithWorkers(2), WithQueueSize(4))

	var completed atomic.Int32
	futures := make([]*Future[int, int], 4)
	for i := 0; i < 4; i++ {
		fut, err := pool.Submit(context.Background(), i, func(ctx context.Context, value int) (int, error) {
			time.Sleep(20 * time.Millisecond)
			completed.Add(1)
			return value, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		futures[i] = fut
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := pool.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if completed.Load() != 4 {
		t.Fatalf("completed = %d, want 4", completed.Load())
	}

	_, err := pool.Submit(context.Background(), 9, func(ctx context.Context, value int) (int, error) {
		return value, nil
	})
	if !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("err = %v, want ErrPoolClosed", err)
	}
}

func TestShutdownTimeoutCancelsQueuedJobs(t *testing.T) {
	pool := NewPool[int, int](WithWorkers(1), WithQueueSize(4))

	started := make(chan struct{})
	_, err := pool.Submit(context.Background(), 1, func(ctx context.Context, value int) (int, error) {
		close(started)
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(time.Second):
			return value, nil
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	<-started

	queued, err := pool.Submit(context.Background(), 2, func(ctx context.Context, value int) (int, error) {
		return value, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := pool.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown err = %v, want deadline exceeded", err)
	}

	res, err := queued.Wait(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.Err == nil {
		t.Fatal("queued job should have been cancelled")
	}
}

func TestHooksAndStats(t *testing.T) {
	var starts atomic.Int32
	var successes atomic.Int32
	pool := NewPool[int, int](
		WithWorkers(2),
		WithHooks(Hooks{
			OnStart:   func(JobInfo) { starts.Add(1) },
			OnSuccess: func(JobInfo) { successes.Add(1) },
		}),
	)
	defer shutdown(t, pool)

	results := pool.Run(context.Background(), []int{1, 2, 3}, func(ctx context.Context, value int) (int, error) {
		return value, nil
	})
	for _, result := range results {
		if result.Err != nil {
			t.Fatal(result.Err)
		}
	}

	stats := pool.Stats()
	if stats.Submitted != 3 || stats.Succeeded != 3 {
		t.Fatalf("stats = %+v", stats)
	}
	if starts.Load() != 3 || successes.Load() != 3 {
		t.Fatalf("hooks starts=%d successes=%d", starts.Load(), successes.Load())
	}
}

func TestNilJobFunction(t *testing.T) {
	pool := NewPool[int, int](WithWorkers(1))
	defer shutdown(t, pool)

	_, err := pool.Submit(context.Background(), 1, nil)
	if !errors.Is(err, ErrNilJob) {
		t.Fatalf("err = %v, want ErrNilJob", err)
	}

	results := pool.Run(context.Background(), []int{1, 2}, nil)
	if !errors.Is(results[0].Err, ErrNilJob) || !errors.Is(results[1].Err, ErrNilJob) {
		t.Fatalf("results = %+v", results)
	}
}

func shutdown[T, R any](t *testing.T, pool *Pool[T, R]) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := pool.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}
