package guard

import (
	"runtime"
	"time"

	"github.com/erick9125/go-concurrency-guard/internal/queue"
	"github.com/erick9125/go-concurrency-guard/retry"
)

const (
	defaultQueueSize = 64
)

// QueueFullPolicy controls Submit when the bounded queue has no free slot.
type QueueFullPolicy int

const (
	// BlockOnFull waits until a worker frees a slot, the submit context
	// is cancelled, or the pool shuts down. This is the default and is
	// the backpressure path.
	BlockOnFull QueueFullPolicy = iota
	// RejectOnFull returns ErrQueueFull immediately when the queue is full.
	RejectOnFull
)

// JobInfo is the payload delivered to execution hooks.
type JobInfo struct {
	// ID is unique within the pool. IDs grow but may have gaps, because
	// submissions that fail also use one.
	ID int64
	// Index matches Result.Index: the position in the batch for Run, and
	// the same number as ID for Submit.
	Index    int
	Attempt  int
	Err      error
	Duration time.Duration
}

// Hooks are optional callbacks invoked around job execution.
// A panicking hook is recovered so it cannot take down a worker.
//
// OnSubmit returns before any other hook of the same job starts. A slow
// OnSubmit therefore delays its job and holds the worker that picked it up.
//
// Every accepted job ends in exactly one OnSuccess or OnFailure. Jobs that
// an expired Shutdown removes from the queue never start: they get OnFailure
// with Attempt 0 and no OnStart, possibly after their Future completes.
type Hooks struct {
	OnSubmit  func(JobInfo)
	OnStart   func(JobInfo)
	OnRetry   func(JobInfo)
	OnSuccess func(JobInfo)
	OnFailure func(JobInfo)
}

// Stats is a snapshot of pool counters at a point in time. Once the pool is
// idle, Submitted equals Succeeded plus Failed.
type Stats struct {
	Submitted   uint64 // jobs accepted into the queue
	Started     uint64 // jobs picked up by a worker to run
	Succeeded   uint64 // jobs that finished without error
	Failed      uint64 // jobs that finished with an error, including dropped ones
	Retried     uint64 // retries across all jobs
	TimedOut    uint64 // failed jobs whose error is a deadline
	Cancelled   uint64 // failed jobs that were cancelled or dropped by Shutdown
	Panicked    uint64 // recovered job panics
	Rejected    uint64 // submissions refused with ErrQueueFull; not in Submitted
	InFlight    int64  // jobs running now
	QueueLength int
	QueueCap    int
	Workers     int
}

type Option func(*config)

type config struct {
	workers       int
	queueSize     int
	queuePolicy   QueueFullPolicy
	jobTimeout    time.Duration
	retry         retry.Strategy
	recoverPanics bool
	hooks         Hooks
}

func defaultConfig() config {
	workers := runtime.GOMAXPROCS(0)
	if workers < 1 {
		workers = 1
	}
	return config{
		workers:       workers,
		queueSize:     defaultQueueSize,
		queuePolicy:   BlockOnFull,
		recoverPanics: true,
	}
}

func (c config) queuePolicyInternal() queue.Policy {
	if c.queuePolicy == RejectOnFull {
		return queue.Reject
	}
	return queue.Block
}

// WithWorkers sets the maximum number of jobs that may run at once.
// Values below 1 are treated as 1.
func WithWorkers(n int) Option {
	return func(c *config) {
		if n < 1 {
			n = 1
		}
		c.workers = n
	}
}

// WithQueueSize sets the bounded submission queue capacity.
// Values below 1 are treated as 1.
func WithQueueSize(n int) Option {
	return func(c *config) {
		if n < 1 {
			n = 1
		}
		c.queueSize = n
	}
}

// WithQueueFullPolicy selects blocking backpressure or immediate rejection
// when the queue is full.
func WithQueueFullPolicy(policy QueueFullPolicy) Option {
	return func(c *config) {
		c.queuePolicy = policy
	}
}

// WithJobTimeout applies a per-attempt deadline. The job function must
// observe ctx for the timeout to take effect. Zero disables the timeout.
func WithJobTimeout(d time.Duration) Option {
	return func(c *config) {
		if d < 0 {
			d = 0
		}
		c.jobTimeout = d
	}
}

// WithRetry enables retries using the given strategy.
func WithRetry(strategy retry.Strategy) Option {
	return func(c *config) {
		c.retry = strategy
	}
}

// WithRecoverPanics controls whether a panicking job becomes an error
// instead of crashing the worker. Recovery is enabled by default.
func WithRecoverPanics(enabled bool) Option {
	return func(c *config) {
		c.recoverPanics = enabled
	}
}

// WithHooks registers execution callbacks.
func WithHooks(h Hooks) Option {
	return func(c *config) {
		c.hooks = h
	}
}

// FixedBackoff is an alias of retry.FixedBackoff.
type FixedBackoff = retry.FixedBackoff

// ExponentialBackoff is an alias of retry.ExponentialBackoff.
type ExponentialBackoff = retry.ExponentialBackoff
