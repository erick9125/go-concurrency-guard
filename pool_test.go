package guard

import (
	"context"
	"errors"
	"fmt"
	"runtime"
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

type zeroAttempts struct{}

func (zeroAttempts) Attempts() int               { return 0 }
func (zeroAttempts) NextDelay(int) time.Duration { return 0 }

func TestStrategyWithZeroAttemptsStillRunsJob(t *testing.T) {
	pool := NewPool[int, int](WithWorkers(1), WithRetry(zeroAttempts{}))
	defer shutdown(t, pool)

	result := pool.Run(context.Background(), []int{4}, func(ctx context.Context, value int) (int, error) {
		return value * 2, nil
	})[0]
	if result.Err != nil || result.Value != 8 || result.Attempts != 1 {
		t.Fatalf("result = %+v, want value 8 after 1 attempt", result)
	}
}

func TestGoexitFailsJobAndKeepsPoolUsable(t *testing.T) {
	exit := func() { runtime.Goexit() }
	double := func(ctx context.Context, value int) (int, error) { return value * 2, nil }

	tests := []struct {
		name    string
		hooks   Hooks
		fn      JobFunc[int, int]
		wantErr error
		failed  uint64
	}{
		{
			name: "job",
			fn: func(ctx context.Context, value int) (int, error) {
				if value == 1 {
					exit()
				}
				return value * 2, nil
			},
			wantErr: ErrJobExited,
			failed:  1,
		},
		{
			name: "start hook",
			hooks: Hooks{OnStart: func(info JobInfo) {
				if info.Index == 0 {
					exit()
				}
			}},
			fn:      double,
			wantErr: ErrJobExited,
			failed:  1,
		},
		{
			name: "success hook",
			hooks: Hooks{OnSuccess: func(info JobInfo) {
				if info.Index == 0 {
					exit()
				}
			}},
			fn: double,
		},
		{
			name:  "job and failure hook",
			hooks: Hooks{OnFailure: func(JobInfo) { exit() }},
			fn: func(ctx context.Context, value int) (int, error) {
				if value == 1 {
					exit()
				}
				return value * 2, nil
			},
			wantErr: ErrJobExited,
			failed:  1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pool := NewPool[int, int](WithWorkers(1), WithHooks(tt.hooks))
			defer shutdown(t, pool)

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			for i, wantErr := range []error{tt.wantErr, nil} {
				fut, err := pool.Submit(ctx, i+1, tt.fn)
				if err != nil {
					t.Fatal(err)
				}
				result, err := fut.Wait(ctx)
				if err != nil {
					t.Fatalf("job %d never finished: %v", i, err)
				}
				if !errors.Is(result.Err, wantErr) {
					t.Fatalf("job %d err = %v, want %v", i, result.Err, wantErr)
				}
			}
			if stats := pool.Stats(); stats.Failed != tt.failed || stats.Succeeded != 2-tt.failed {
				t.Fatalf("stats = %+v, want %d failed", stats, tt.failed)
			}
		})
	}
}

func TestRepeatedShutdownHonorsContext(t *testing.T) {
	pool := NewPool[int, int](WithWorkers(1))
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

	for i := 0; i < 2; i++ {
		if err := shutdownWithin(t, pool, 20*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("shutdown %d err = %v, want deadline exceeded", i, err)
		}
	}
	close(release)
	shutdown(t, pool)
}

func TestShutdownTimeoutNotBlockedBySubmitHook(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	pool := NewPool[int, int](WithWorkers(1), WithHooks(Hooks{
		OnSubmit: func(JobInfo) {
			close(entered)
			<-release
		},
	}))
	go func() {
		_, _ = pool.Submit(context.Background(), 1, func(ctx context.Context, value int) (int, error) {
			return value, nil
		})
	}()
	<-entered

	err := shutdownWithin(t, pool, 20*time.Millisecond)
	close(release)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown err = %v, want deadline exceeded", err)
	}
	shutdown(t, pool)
}

func TestExpiredShutdownNeverRunsQueuedJobs(t *testing.T) {
	const workers, queued = 4, 32
	for round := 0; round < 100; round++ {
		pool := NewPool[int, int](WithWorkers(workers), WithQueueSize(queued))

		var busy sync.WaitGroup
		busy.Add(workers)
		for i := 0; i < workers; i++ {
			_, err := pool.Submit(context.Background(), i, func(ctx context.Context, value int) (int, error) {
				busy.Done()
				<-ctx.Done()
				return 0, ctx.Err()
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		busy.Wait()

		var executed atomic.Int32
		futures := make([]*Future[int, int], queued)
		for i := range futures {
			fut, err := pool.Submit(context.Background(), i, func(ctx context.Context, value int) (int, error) {
				executed.Add(1)
				return value, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			futures[i] = fut
		}

		if err := shutdownWithin(t, pool, time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("shutdown err = %v, want deadline exceeded", err)
		}
		for i, fut := range futures {
			result, err := fut.Wait(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if !errors.Is(result.Err, context.DeadlineExceeded) {
				t.Fatalf("queued job %d err = %v, want deadline exceeded", i, result.Err)
			}
		}
		if n := executed.Load(); n != 0 {
			t.Fatalf("%d queued jobs ran after shutdown expired", n)
		}
		shutdown(t, pool)
	}
}

func TestTimeoutKeepsJobErrorAndRetries(t *testing.T) {
	errDisk := errors.New("disk full")
	tests := []struct {
		name string
		err  error
	}{
		{"unrelated error", errDisk},
		{"wrapped cancellation", fmt.Errorf("%w: %w", errDisk, context.Canceled)},
		{"wrapped deadline", fmt.Errorf("%w: %w", errDisk, context.DeadlineExceeded)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pool := NewPool[int, int](
				WithWorkers(1),
				WithJobTimeout(5*time.Millisecond),
				WithRetry(FixedBackoff{MaxAttempts: 2, Delay: time.Millisecond}),
			)
			defer shutdown(t, pool)

			result := pool.Run(context.Background(), []int{1}, func(ctx context.Context, value int) (int, error) {
				<-ctx.Done()
				return 0, tt.err
			})[0]
			if !errors.Is(result.Err, errDisk) || !errors.Is(result.Err, context.DeadlineExceeded) {
				t.Fatalf("err = %v, want both the job error and deadline exceeded", result.Err)
			}
			if result.Attempts != 2 {
				t.Fatalf("attempts = %d, want 2", result.Attempts)
			}
			if stats := pool.Stats(); stats.TimedOut != 1 || stats.Cancelled != 0 {
				t.Fatalf("stats = %+v, want 1 timed out", stats)
			}
		})
	}
}

func TestCancelledSubmitIsNotCounted(t *testing.T) {
	pool := NewPool[int, int](WithWorkers(1))
	defer shutdown(t, pool)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for i := 0; i < 100; i++ {
		_, err := pool.Submit(ctx, i, func(ctx context.Context, value int) (int, error) {
			return value, nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("submit %d err = %v, want canceled", i, err)
		}
	}
	if stats := pool.Stats(); stats.Submitted != 0 || stats.Cancelled != 0 || stats.Rejected != 0 {
		t.Fatalf("stats = %+v, want no counted jobs", stats)
	}
}

func TestExpiredShutdownAccountsForDroppedJobs(t *testing.T) {
	const queued = 8
	release := make(chan struct{})
	tests := []struct {
		name      string
		onFailure func()
	}{
		{"plain hook", func() {}},
		{"blocked hook", func() { <-release }},
		{"goexit hook", func() { runtime.Goexit() }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var failures, dropped atomic.Int32
			pool := NewPool[int, int](WithWorkers(1), WithQueueSize(queued), WithHooks(Hooks{
				OnFailure: func(info JobInfo) {
					failures.Add(1)
					if info.Attempt == 0 && errors.Is(info.Err, context.DeadlineExceeded) {
						dropped.Add(1)
					}
					tt.onFailure()
				},
			}))

			started := make(chan struct{})
			futures := make([]*Future[int, int], queued+1)
			for i := range futures {
				fut, err := pool.Submit(context.Background(), i, func(ctx context.Context, value int) (int, error) {
					close(started)
					<-ctx.Done()
					return 0, ctx.Err()
				})
				if err != nil {
					t.Fatal(err)
				}
				futures[i] = fut
				if i == 0 {
					<-started
				}
			}

			err := shutdownWithin(t, pool, 20*time.Millisecond)
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("shutdown err = %v, want deadline exceeded", err)
			}
			if tt.name == "blocked hook" {
				close(release)
			}
			shutdown(t, pool)

			stats := pool.Stats()
			if stats.Submitted != queued+1 || stats.Failed != queued+1 || stats.Cancelled != queued+1 || stats.TimedOut != 0 {
				t.Fatalf("stats = %+v, want %d submitted, failed and cancelled", stats, queued+1)
			}
			if failures.Load() != queued+1 || dropped.Load() != queued {
				t.Fatalf("OnFailure calls = %d (%d dropped), want %d (%d)", failures.Load(), dropped.Load(), queued+1, queued)
			}
			for i, fut := range futures {
				select {
				case <-fut.Done():
				default:
					t.Fatalf("job %d never completed", i)
				}
			}
		})
	}
}

func TestHookIndexMatchesResultAndIDIsUnique(t *testing.T) {
	var mu sync.Mutex
	inputs := make(map[int64]int) // job ID to batch index
	pool := NewPool[int, int](WithWorkers(2), WithHooks(Hooks{
		OnSuccess: func(info JobInfo) {
			mu.Lock()
			defer mu.Unlock()
			inputs[info.ID] = info.Index
		},
	}))
	defer shutdown(t, pool)

	const batches, size = 3, 4
	for batch := 0; batch < batches; batch++ {
		results := pool.Run(context.Background(), make([]int, size), func(ctx context.Context, value int) (int, error) {
			return value, nil
		})
		for i, result := range results {
			if result.Index != i {
				t.Fatalf("batch %d result %d index = %d", batch, i, result.Index)
			}
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(inputs) != batches*size {
		t.Fatalf("got %d distinct IDs, want %d", len(inputs), batches*size)
	}
	for id, index := range inputs {
		if want := int(id) % size; index != want {
			t.Fatalf("job ID %d hook index = %d, want %d", id, index, want)
		}
	}
}

func TestOnSubmitRunsBeforeOtherHooks(t *testing.T) {
	var announced sync.Map
	var early atomic.Int32
	check := func(info JobInfo) {
		if _, ok := announced.Load(info.ID); !ok {
			early.Add(1)
		}
	}
	pool := NewPool[int, int](WithWorkers(2), WithQueueSize(8), WithHooks(Hooks{
		OnSubmit: func(info JobInfo) {
			time.Sleep(2 * time.Millisecond)
			announced.Store(info.ID, true)
		},
		OnStart:   check,
		OnFailure: check,
	}))

	for i := 0; i < 8; i++ {
		_, err := pool.Submit(context.Background(), i, func(ctx context.Context, value int) (int, error) {
			<-ctx.Done()
			return 0, ctx.Err()
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := shutdownWithin(t, pool, 10*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown err = %v, want deadline exceeded", err)
	}
	shutdown(t, pool)
	if n := early.Load(); n != 0 {
		t.Fatalf("%d hooks ran before OnSubmit returned", n)
	}
}

func TestGoexitInSubmitHookDoesNotBlockPool(t *testing.T) {
	pool := NewPool[int, int](WithWorkers(1), WithHooks(Hooks{
		OnSubmit: func(JobInfo) { runtime.Goexit() },
	}))
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		_, _ = pool.Submit(context.Background(), 1, func(ctx context.Context, value int) (int, error) {
			return value, nil
		})
	}()
	<-exited
	shutdown(t, pool)
	if stats := pool.Stats(); stats.Succeeded != 1 {
		t.Fatalf("stats = %+v, want 1 succeeded", stats)
	}
}

func TestInFlightIsZeroOnceJobsComplete(t *testing.T) {
	pool := NewPool[int, int](WithWorkers(2))
	defer shutdown(t, pool)

	for i := 0; i < 2000; i++ {
		pool.Run(context.Background(), []int{i}, func(ctx context.Context, value int) (int, error) {
			if value%100 == 0 {
				runtime.Goexit()
			}
			return value, nil
		})
		if n := pool.Stats().InFlight; n != 0 {
			t.Fatalf("run %d: InFlight = %d, want 0", i, n)
		}
	}
}

func TestPanicErrorExposesCause(t *testing.T) {
	for _, cause := range []error{errors.New("cause"), context.Canceled, context.DeadlineExceeded} {
		t.Run(cause.Error(), func(t *testing.T) {
			pool := NewPool[int, int](
				WithWorkers(1),
				WithRetry(FixedBackoff{MaxAttempts: 3, Delay: time.Millisecond}),
			)
			defer shutdown(t, pool)

			result := pool.Run(context.Background(), []int{1}, func(ctx context.Context, value int) (int, error) {
				panic(cause)
			})[0]
			if !errors.Is(result.Err, ErrPanic) || !errors.Is(result.Err, cause) {
				t.Fatalf("err = %v, want both ErrPanic and the cause", result.Err)
			}
			if result.Attempts != 1 {
				t.Fatalf("attempts = %d, want 1", result.Attempts)
			}
			stats := pool.Stats()
			if stats.Panicked != 1 || stats.Failed != 1 || stats.TimedOut != 0 || stats.Cancelled != 0 {
				t.Fatalf("stats = %+v, want only a panic", stats)
			}
		})
	}
}

// shutdownWithin calls Shutdown with the given timeout and fails the test if
// the call does not return shortly after it expires.
func shutdownWithin[T, R any](t *testing.T, pool *Pool[T, R], timeout time.Duration) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- pool.Shutdown(ctx) }()
	select {
	case err := <-done:
		return err
	case <-time.After(timeout + 2*time.Second):
		t.Fatal("Shutdown ignored its context")
		return nil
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
