# Go Concurrency Guard

A resilient concurrency toolkit for Go with bounded worker pools, retries, backpressure, timeouts, cancellation, graceful shutdown, and race-safe execution.

Go Concurrency Guard runs many jobs without launching unbounded goroutines. A pool owns a fixed set of workers, a queue with a hard capacity, and the coordination needed to retry, time out, cancel, and shut down that work safely.

[Español](README.es.md)

**Topics:** `go` `golang` `concurrency` `goroutines` `channels` `worker-pool` `backpressure` `retry` `resilience` `context` `developer-tools` `reliability`

## Problem

The usual starting point is:

```go
go func() {
    task()
}()
```

That is enough for one fire-and-forget call. It is not enough for 1,000 jobs:

```
1000 jobs
   ↓
queue limited
   ↓
8 workers
   ↓
job fails
   ↓
retry + backoff
   ↓
timeout / cancellation
   ↓
result
```

Without a bound, the process creates a goroutine per job, memory grows with the backlog, and a slow dependency turns into an outage. This library keeps concurrency predictable.

## Features

- Generic `Pool[T, R]`
- Configurable worker count
- Bounded queue with a maximum capacity
- `Submit` for individual jobs and `Run` for a batch
- Blocking backpressure or immediate rejection when the queue is full
- Per-attempt job timeout
- Global cancellation with `context.Context`
- Retry with fixed or exponential backoff and jitter
- Typed results and a per-job error
- Configurable panic recovery
- Graceful shutdown
- Atomic statistics and optional execution hooks
- Concurrent tests, `go test -race ./...`, and benchmarks

0.1 does **not** include Redis, persistence, distributed workers, Kafka, cron, a dashboard, Kubernetes, priorities, DAGs, workflows, or persistent scheduling.

## Installation

```bash
go get github.com/erick9125/go-concurrency-guard
```

Requires Go 1.24 or newer.

## Quick start

```go
pool := guard.NewPool[int, int](
    guard.WithWorkers(4),
)

results := pool.Run(
    context.Background(),
    []int{1, 2, 3, 4, 5},
    func(ctx context.Context, value int) (int, error) {
        return value * 2, nil
    },
)
```

`Run` never executes more than four jobs at the same time. Call `Shutdown` when the pool is no longer needed so workers can exit.

A fuller setup:

```go
pool := guard.NewPool[int, int](
    guard.WithWorkers(8),
    guard.WithQueueSize(100),
    guard.WithRetry(guard.ExponentialBackoff{
        MaxAttempts:  3,
        InitialDelay: 50 * time.Millisecond,
        MaxDelay:     time.Second,
        Jitter:       0.2,
    }),
    guard.WithJobTimeout(5 * time.Second),
)
defer pool.Shutdown(context.Background())

results := pool.Run(ctx, jobs, handle)
```

See `examples/basic`, `examples/retry`, and `examples/shutdown`.

## Architecture

```
Submit / Run
    ↓
bounded queue
    ↓
N workers
    ↓
timeout + retry/backoff
    ↓
typed Result[T, R]
```

Workers are started in `NewPool` and stopped in `Shutdown`. The queue is a buffered channel wrapped so a full buffer can either block the producer or reject the job. Lifecycle flags are mutex-protected; counters use `sync/atomic`.

`internal/` packages are not a public Go API.

## Queue policy

`WithQueueSize` sets the buffer capacity. When that buffer is full:

| Policy | Behavior |
| --- | --- |
| `BlockOnFull` (default) | `Submit` waits until a worker takes a job, the submit context ends, or the pool shuts down. This is backpressure. |
| `RejectOnFull` | `Submit` returns `ErrQueueFull` immediately. |

`Run` uses the same policy. With blocking, a batch larger than the queue is submitted as workers drain it. With rejection, jobs that cannot enter the queue receive `ErrQueueFull` in their result.

## Timeouts and cancellation

`WithJobTimeout` applies a deadline to each attempt. The job function must return when `ctx` is done. Go cannot forcibly stop a goroutine that ignores cancellation.

The context passed to `Run` or `Submit` is the parent of every attempt. Cancelling it stops retries and is visible to jobs that select on `ctx.Done()`.

If the job returns its own error after the deadline, the result keeps both: `errors.Is` matches `context.DeadlineExceeded` and the job error.

A job timeout can be retried if attempts remain and the parent context is still alive. Parent cancellation and panics are not retried.

## Retry, backoff, and jitter

```go
guard.WithRetry(guard.FixedBackoff{
    MaxAttempts: 3,
    Delay:       100 * time.Millisecond,
    Jitter:      0.1,
})

guard.WithRetry(guard.ExponentialBackoff{
    MaxAttempts:  4,
    InitialDelay: 50 * time.Millisecond,
    MaxDelay:     time.Second,
    Multiplier:   2,
    Jitter:       0.2,
})
```

`MaxAttempts` includes the first try. A job always runs at least once, even if a custom `Strategy` returns less than 1 from `Attempts`. Jitter spreads each delay across `[delay*(1-jitter), delay*(1+jitter)]`; exponential backoff cuts that range at `MaxDelay`. A `Delay` or `InitialDelay` of zero falls back to 100ms. Backoff sleeps are cancelled with the job context.

## Panic recovery

Recovery is enabled by default. A panicking job becomes a `*PanicError` that matches `ErrPanic` with `errors.Is` (and the original error, if the job panicked with one), and the worker stays alive. Disable recovery with `WithRecoverPanics(false)` only when a panic should crash the process.

Panics are not retried.

A job that ends its goroutine with `runtime.Goexit` (for example through `t.FailNow`) fails with `ErrJobExited`. It is not retried, and the pool replaces the worker.

## Shutdown

```go
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
if err := pool.Shutdown(ctx); err != nil {
    // queued jobs were cancelled; in-flight jobs were asked to stop
}
```

`Shutdown` stops accepting work and waits for submitted jobs. If `ctx` expires, the pool cancels its jobs, completes queued work with that error, and returns `ctx.Err()`. After shutdown, `Submit` returns `ErrPoolClosed`.

`Shutdown` can be called again, for example to keep waiting after a timeout. Each call honors its own `ctx`, and any call whose `ctx` expires cancels the remaining jobs. Do not call it from a job of the same pool with an unbounded context: the job would wait for itself.

## Results and stats

Each `Result[T, R]` carries the input index, the input value, the typed output, the error, the attempt count, and the duration.

```go
stats := pool.Stats()
```

`Stats` reports submitted, started, succeeded, failed, retried, timed out, cancelled, panicked, and rejected counts, plus in-flight jobs and queue occupancy.

Once the pool is idle, `Submitted` equals `Succeeded + Failed`. Timed out and cancelled jobs are part of `Failed`. Submissions that never enter the queue are not counted as submitted; only those refused with `ErrQueueFull` add to `Rejected`.

Hooks (`OnSubmit`, `OnStart`, `OnRetry`, `OnSuccess`, `OnFailure`) run on the worker or submit path. A panicking hook is recovered.

`JobInfo.Index` matches `Result.Index`, and `JobInfo.ID` is unique within the pool, which tells apart jobs from different `Run` calls. `OnSubmit` returns before the other hooks of the same job start, so keep it fast: it delays the job and holds a worker.

Jobs dropped from the queue by an expired `Shutdown` never start: they trigger `OnFailure` with `Attempt` 0 and no `OnStart`.

## Testing

```bash
go test ./...
go test -race ./...
go vet ./...
gofmt -l .
```

Integration coverage for 1,000 jobs, a queue of 100, and 8 workers lives in `tests/`.

## Benchmarks

```bash
go test -bench=. -benchmem ./...
```

Run that command on your machine and publish the numbers you actually measured. This repository does not invent overhead figures.

## Limitations

- In-process only
- Cooperative cancellation: jobs must observe `context.Context`
- No nested waits: a job that calls `Run`, or waits on a `Future`, of its own pool can deadlock once every worker is waiting. Use a separate pool
- No rate limiter in 0.1
- No persistent queue, priorities, or DAG execution

## Roadmap

- **0.2.0:** optional rate limiting
- **0.3.0:** richer metrics exporters
- Later: only if the in-process pool is no longer enough

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

MIT. See [LICENSE](LICENSE).
