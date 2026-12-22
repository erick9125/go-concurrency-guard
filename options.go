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
	Index    int
	Attempt  int
	Err      error
	Duration time.Duration
}

// Hooks are optional callbacks invoked around job execution.
// A panicking hook is recovered so it cannot take down a worker.
type Hooks struct {
	OnSubmit  func(JobInfo)
	OnStart   func(JobInfo)
	OnRetry   func(JobInfo)
	OnSuccess func(JobInfo)
	OnFailure func(JobInfo)
}

// Stats is a snapshot of pool counters at a point in time.
type Stats struct {
	Submitted   uint64
	Started     uint64
	Succeeded   uint64
	Failed      uint64
	Retried     uint64
	TimedOut    uint64
	Cancelled   uint64
	Panicked    uint64
	Rejected    uint64
	InFlight    int64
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
