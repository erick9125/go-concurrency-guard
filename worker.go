package guard

import (
	"context"
	"errors"
	"fmt"
	"time"
)

func (p *Pool[T, R]) worker() {
	var current *job[T, R]
	defer func() {
		if current == nil {
			p.workerWG.Done()
			return
		}
		// The goroutine is unwinding with a job unfinished: either an
		// unrecovered panic, which must keep crashing, or runtime.Goexit.
		if rec := recover(); rec != nil {
			panic(rec)
		}
		p.replaceWorker(current)
	}()

	for {
		select {
		case j := <-p.queue.Recv():
			current = j
			j.awaitAnnounced()
			// Job contexts observe the pool context asynchronously, so check
			// it directly before starting anything.
			if p.poolCtx.Err() != nil {
				p.drop(j)
				p.notify(j)
				j.future.complete(j.result)
			} else {
				p.runJob(j)
			}
			current = nil
			p.jobsWG.Done()
		case <-p.stopWorkers:
			return
		}
	}
}

// replaceWorker finishes a job that ended its goroutine with runtime.Goexit
// and starts a new worker, which inherits the exiting worker's workerWG slot.
func (p *Pool[T, R]) replaceWorker(j *job[T, R]) {
	// Deferred because a hook may call runtime.Goexit as well.
	defer func() {
		j.future.complete(j.result)
		p.jobsWG.Done()
		go p.worker()
	}()
	if !j.settled {
		var zero R
		p.settle(j, zero, ErrJobExited)
	}
}

func (p *Pool[T, R]) runJob(j *job[T, R]) {
	j.started = time.Now()
	p.metrics.Started.Add(1)
	p.metrics.InFlight.Add(1)
	defer func() {
		if j.cancel != nil {
			j.cancel()
		}
	}()

	p.callHook(p.cfg.hooks.OnStart, j.info(1))

	maxAttempts := 1
	if p.cfg.retry != nil {
		maxAttempts = max(1, p.cfg.retry.Attempts())
	}

	var (
		value   R
		lastErr error
	)

	for j.attempts < maxAttempts {
		if err := p.interrupted(j); err != nil {
			lastErr = err
			break
		}

		j.attempts++
		value, lastErr = p.invoke(j)
		if lastErr == nil || j.attempts >= maxAttempts || !p.retryable(lastErr, j.ctx) {
			break
		}

		delay := p.cfg.retry.NextDelay(j.attempts)
		p.metrics.Retried.Add(1)
		info := j.info(j.attempts)
		info.Err = lastErr
		p.callHook(p.cfg.hooks.OnRetry, info)
		if err := sleep(j.ctx, delay); err != nil {
			lastErr = err
			break
		}
	}

	if lastErr != nil {
		var zero R
		value = zero
	}
	p.settle(j, value, lastErr)
	j.future.complete(j.result)
}

// interrupted reports why a job must not start another attempt, if any.
func (p *Pool[T, R]) interrupted(j *job[T, R]) error {
	if err := j.ctx.Err(); err != nil {
		return err
	}
	return p.poolCtx.Err()
}

// settle records the outcome of a job and runs its final hook. The caller
// completes the future.
func (p *Pool[T, R]) settle(j *job[T, R], value R, err error) {
	p.record(j, value, err)
	p.notify(j)
}

// drop records a job that will never start because the pool was cancelled.
func (p *Pool[T, R]) drop(j *job[T, R]) {
	j.cancel()
	var zero R
	p.record(j, zero, context.Cause(p.poolCtx))
}

func (p *Pool[T, R]) record(j *job[T, R], value R, err error) {
	var duration time.Duration
	if !j.started.IsZero() {
		duration = time.Since(j.started)
		// Before the future completes, so waiters see an accurate count.
		p.metrics.InFlight.Add(-1)
	}
	j.result = Result[T, R]{
		Index:    j.index,
		Input:    j.value,
		Value:    value,
		Err:      err,
		Attempts: j.attempts,
		Duration: duration,
	}
	j.settled = true

	if err == nil {
		p.metrics.Succeeded.Add(1)
		return
	}
	p.metrics.Failed.Add(1)
	switch {
	case j.started.IsZero():
		// Dropped by Shutdown. The error may be the shutdown deadline, which
		// is not a job timeout.
		p.metrics.Cancelled.Add(1)
	case errors.Is(err, ErrPanic):
		// Counted in Panicked, even if the panic value is a context error.
	case errors.Is(err, context.DeadlineExceeded):
		p.metrics.TimedOut.Add(1)
	case errors.Is(err, context.Canceled):
		p.metrics.Cancelled.Add(1)
	}
}

// notify runs the final hook for a recorded job.
func (p *Pool[T, R]) notify(j *job[T, R]) {
	hook := p.cfg.hooks.OnSuccess
	if j.result.Err != nil {
		hook = p.cfg.hooks.OnFailure
	}
	info := j.info(j.attempts)
	info.Err = j.result.Err
	info.Duration = j.result.Duration
	p.callHook(hook, info)
}

// notifyDropped runs the final hook of each job in order and releases it.
// Each step hands over to a new goroutine because a hook may call
// runtime.Goexit; only one runs at a time.
func (p *Pool[T, R]) notifyDropped(jobs []*job[T, R]) {
	if len(jobs) == 0 {
		return
	}
	defer func() {
		p.jobsWG.Done()
		go p.notifyDropped(jobs[1:])
	}()
	jobs[0].awaitAnnounced()
	p.notify(jobs[0])
}

func (p *Pool[T, R]) invoke(j *job[T, R]) (value R, err error) {
	ctx := j.ctx
	var cancel context.CancelFunc
	if p.cfg.jobTimeout > 0 {
		ctx, cancel = context.WithTimeout(j.ctx, p.cfg.jobTimeout)
		defer cancel()
	}

	defer func() {
		if rec := recover(); rec != nil {
			if !p.cfg.recoverPanics {
				panic(rec)
			}
			err = newPanicError(rec)
			p.metrics.Panicked.Add(1)
		}
	}()

	value, err = j.fn(ctx, j.value)
	if err != nil && ctx.Err() != nil && j.ctx.Err() == nil && !errors.Is(err, context.DeadlineExceeded) {
		// The attempt timed out: report it without hiding the job's error.
		err = fmt.Errorf("%w: %w", ctx.Err(), err)
	}
	return value, err
}

func (p *Pool[T, R]) retryable(err error, ctx context.Context) bool {
	if err == nil {
		return false
	}
	if ctx.Err() != nil {
		return false
	}
	// A timed-out attempt stays retryable even if the job also reports
	// a cancellation of its own.
	if errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, ErrPanic) {
		return false
	}
	return true
}

func (p *Pool[T, R]) callHook(hook func(JobInfo), info JobInfo) {
	if hook == nil {
		return
	}
	defer func() {
		_ = recover()
	}()
	hook(info)
}

func sleep(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
