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
- Concurrent tests, race detector coverage, and benchmarks
