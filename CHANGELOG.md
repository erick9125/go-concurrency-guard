# Changelog

All notable changes to this project are documented in this file.

## 0.1.0 - unreleased

Initial release of Go Concurrency Guard.

- Generic `Pool[T, R]` with a configurable worker count
- Bounded submission queue with blocking backpressure or immediate rejection
- `Submit` and `Run` with typed results in input order
- Per-attempt job timeouts and global cancellation through `context.Context`
- Retry strategies with fixed and exponential backoff plus jitter
- Configurable panic recovery
- Graceful shutdown that drains in-flight work
- Atomic execution statistics and optional hooks
- `ErrJobExited` for jobs that end through `runtime.Goexit`; the worker is replaced
- `Shutdown` can be called repeatedly, and each call honors its own context
- Jobs always run at least once, whatever a custom retry strategy returns
- A timed-out attempt reports both the deadline and the error returned by the job
- `Submit` never accepts a job whose context has already ended
- Jobs dropped by an expired `Shutdown` count as failed and trigger `OnFailure`
- Exponential backoff never waits longer than `MaxDelay`, jitter included
- Hooks receive a pool-wide `JobInfo.ID`, and `JobInfo.Index` matches `Result.Index`
- `OnSubmit` always returns before the other hooks of its job start
- `PanicError` exposes the original error when a job panics with one
- Concurrent tests, race detector coverage, and benchmarks
