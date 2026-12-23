package guard

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/erick9125/go-concurrency-guard/internal/metrics"
	"github.com/erick9125/go-concurrency-guard/internal/queue"
)

// Pool runs jobs with a fixed worker count and a bounded queue.
// Create it with NewPool and release workers with Shutdown.
type Pool[T, R any] struct {
	cfg     config
	queue   *queue.Queue[*job[T, R]]
	metrics *metrics.Counters

	mu          sync.Mutex
	closed      bool
	submitWG    sync.WaitGroup
	jobsWG      sync.WaitGroup
	workerWG    sync.WaitGroup
	poolCtx     context.Context
	poolCancel  context.CancelCauseFunc
	stopWorkers chan struct{}
	stopped     chan struct{}
	nextID      atomic.Int64
}

// NewPool builds a pool and starts its workers immediately.
func NewPool[T, R any](opts ...Option) *Pool[T, R] {
	cfg := defaultConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	ctx, cancel := context.WithCancelCause(context.Background())
	p := &Pool[T, R]{
		cfg:         cfg,
		queue:       queue.New[*job[T, R]](cfg.queueSize),
		metrics:     &metrics.Counters{},
		poolCtx:     ctx,
		poolCancel:  cancel,
		stopWorkers: make(chan struct{}),
		stopped:     make(chan struct{}),
	}
	p.startWorkers()
	return p
}

func (p *Pool[T, R]) startWorkers() {
	p.workerWG.Add(p.cfg.workers)
	for i := 0; i < p.cfg.workers; i++ {
		go p.worker()
	}
}

// Submit enqueues value for execution. The returned Future completes
// when the job finishes, including retries.
func (p *Pool[T, R]) Submit(ctx context.Context, value T, fn JobFunc[T, R]) (*Future[T, R], error) {
	return p.submit(ctx, -1, value, fn)
}

// submit enqueues a job. A negative index means the job is not part of a
// batch and uses its ID as index.
func (p *Pool[T, R]) submit(ctx context.Context, index int, value T, fn JobFunc[T, R]) (*Future[T, R], error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil, ErrNilJob
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, ErrPoolClosed
	}
	p.submitWG.Add(1)
	p.jobsWG.Add(1)
	p.mu.Unlock()
	defer p.submitWG.Done()

	jobCtx, cancel := mergeContext(ctx, p.poolCtx)
	fut := newFuture[T, R]()
	id := p.nextID.Add(1) - 1
	if index < 0 {
		index = int(id)
	}
	j := &job[T, R]{
		id:     id,
		index:  index,
		value:  value,
		fn:     fn,
		ctx:    jobCtx,
		cancel: cancel,
		future: fut,
	}
	if p.cfg.hooks.OnSubmit != nil {
		j.announced = make(chan struct{})
		// Deferred because the hook may call runtime.Goexit.
		defer close(j.announced)
	}

	if err := p.queue.Send(ctx, j, p.cfg.queuePolicyInternal()); err != nil {
		cancel()
		p.jobsWG.Done()
		mapped := mapQueueError(err)
		if errors.Is(mapped, ErrQueueFull) {
			p.metrics.Rejected.Add(1)
		}
		return nil, mapped
	}

	p.metrics.Submitted.Add(1)
	p.callHook(p.cfg.hooks.OnSubmit, j.info(0))
	return fut, nil
}

// Run executes every value with fn and returns results in input order.
// When the queue is full and the policy is BlockOnFull, Run waits.
// Jobs that cannot be submitted receive the submit error.
//
// Do not call Run from a job of the same pool: the job holds a worker while
// it waits, so the pool deadlocks once every worker is waiting. Use a
// separate pool for nested work.
func (p *Pool[T, R]) Run(ctx context.Context, values []T, fn JobFunc[T, R]) []Result[T, R] {
	if ctx == nil {
		ctx = context.Background()
	}

	results := make([]Result[T, R], len(values))
	if len(values) == 0 {
		return results
	}
	if fn == nil {
		for i, value := range values {
			results[i] = Result[T, R]{Index: i, Input: value, Err: ErrNilJob}
		}
		return results
	}

	futures := make([]*Future[T, R], len(values))
	for i, value := range values {
		fut, err := p.submit(ctx, i, value, fn)
		if err != nil {
			results[i] = Result[T, R]{Index: i, Input: value, Err: err}
			if ctx.Err() != nil {
				for j := i + 1; j < len(values); j++ {
					results[j] = Result[T, R]{Index: j, Input: values[j], Err: ctx.Err()}
				}
				break
			}
			continue
		}
		futures[i] = fut
	}

	for i, fut := range futures {
		if fut == nil {
			continue
		}
		res, err := fut.Wait(context.Background())
		if err != nil {
			results[i] = Result[T, R]{Index: i, Input: values[i], Err: err}
			continue
		}
		results[i] = res
	}
	return results
}

// Shutdown stops accepting jobs and waits for in-flight work.
// If ctx expires, queued jobs are cancelled and Shutdown returns ctx.Err().
// In-flight jobs are asked to stop through the pool context; they must
// observe cancellation for a timed shutdown to finish promptly.
//
// Shutdown may be called more than once. Every call waits for the workers
// to exit, bounded by its own ctx. A job must not call Shutdown on its own
// pool with an unbounded ctx, since it would wait for itself.
func (p *Pool[T, R]) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	p.mu.Lock()
	first := !p.closed
	p.closed = true
	p.mu.Unlock()

	if first {
		p.queue.Close()
		go p.stopWhenIdle()
	}

	// Prefer success when the pool has already stopped.
	select {
	case <-p.stopped:
		return nil
	default:
	}

	select {
	case <-p.stopped:
		return nil
	case <-ctx.Done():
		p.poolCancel(ctx.Err())
		p.drainQueued()
		return ctx.Err()
	}
}

// stopWhenIdle runs once, after the pool is closed. It waits for accepted
// jobs, then releases the workers.
func (p *Pool[T, R]) stopWhenIdle() {
	p.submitWG.Wait()
	p.jobsWG.Wait()
	close(p.stopWorkers)
	p.workerWG.Wait()
	p.poolCancel(nil)
	close(p.stopped)
}

// Stats returns a race-safe snapshot of pool counters.
func (p *Pool[T, R]) Stats() Stats {
	snap := p.metrics.Snapshot()
	return Stats{
		Submitted:   snap.Submitted,
		Started:     snap.Started,
		Succeeded:   snap.Succeeded,
		Failed:      snap.Failed,
		Retried:     snap.Retried,
		TimedOut:    snap.TimedOut,
		Cancelled:   snap.Cancelled,
		Panicked:    snap.Panicked,
		Rejected:    snap.Rejected,
		InFlight:    snap.InFlight,
		QueueLength: p.queue.Len(),
		QueueCap:    p.queue.Cap(),
		Workers:     p.cfg.workers,
	}
}

// drainQueued completes every queued job without running it. Hooks run in
// the background so a slow one cannot hold Shutdown past its deadline.
func (p *Pool[T, R]) drainQueued() {
	var dropped []*job[T, R]
	for {
		j, ok := p.queue.TryRecv()
		if !ok {
			break
		}
		p.drop(j)
		j.future.complete(j.result)
		dropped = append(dropped, j)
	}
	go p.notifyDropped(dropped)
}

func mapQueueError(err error) error {
	switch {
	case errors.Is(err, queue.ErrFull):
		return ErrQueueFull
	case errors.Is(err, queue.ErrClosed):
		return ErrPoolClosed
	default:
		return err
	}
}

func mergeContext(submitCtx, poolCtx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(submitCtx)
	stop := context.AfterFunc(poolCtx, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}
