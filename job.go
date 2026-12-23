package guard

import (
	"context"
	"time"
)

// JobFunc is the unit of work executed by a pool. Implementations
// should return promptly when ctx is cancelled or times out.
type JobFunc[T, R any] func(ctx context.Context, value T) (R, error)

type job[T, R any] struct {
	id     int64
	index  int
	value  T
	fn     JobFunc[T, R]
	ctx    context.Context
	cancel context.CancelFunc
	future *Future[T, R]

	// announced is closed once OnSubmit has returned. It is nil without that hook.
	announced chan struct{}

	// Execution state, touched only by the worker goroutine running the job.
	started  time.Time
	attempts int
	settled  bool
	result   Result[T, R]
}

// awaitAnnounced keeps later hooks from overtaking OnSubmit.
func (j *job[T, R]) awaitAnnounced() {
	if j.announced != nil {
		<-j.announced
	}
}

func (j *job[T, R]) info(attempt int) JobInfo {
	return JobInfo{ID: j.id, Index: j.index, Attempt: attempt}
}
