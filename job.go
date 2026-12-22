package guard

import (
	"context"
	"time"
)

// JobFunc is the unit of work executed by a pool. Implementations
// should return promptly when ctx is cancelled or times out.
type JobFunc[T, R any] func(ctx context.Context, value T) (R, error)

type job[T, R any] struct {
	index  int
	value  T
	fn     JobFunc[T, R]
	ctx    context.Context
	cancel context.CancelFunc
	future *Future[T, R]

	// Execution state, touched only by the worker goroutine running the job.
	started  time.Time
	attempts int
	settled  bool
	result   Result[T, R]
}
