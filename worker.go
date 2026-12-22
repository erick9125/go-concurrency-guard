package guard

import (
	"context"
	"errors"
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
			// Job contexts observe the pool context asynchronously, so check
			// it directly before starting anything.
			if p.poolCtx.Err() != nil {
				p.finishCancelled(j, context.Cause(p.poolCtx))
				continue
			}
			current = j
			p.runJob(j)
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
	defer p.metrics.InFlight.Add(-1)
	defer func() {
		if j.cancel != nil {
			j.cancel()
		}
	}()

	p.callHook(p.cfg.hooks.OnStart, JobInfo{Index: j.index, Attempt: 1})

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
		p.callHook(p.cfg.hooks.OnRetry, JobInfo{
			Index:   j.index,
			Attempt: j.attempts,
			Err:     lastErr,
		})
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
	j.result = Result[T, R]{
		Index:    j.index,
		Input:    j.value,
		Value:    value,
		Err:      err,
		Attempts: j.attempts,
		Duration: time.Since(j.started),
	}
	j.settled = true

	hook := p.cfg.hooks.OnSuccess
	if err != nil {
		hook = p.cfg.hooks.OnFailure
		p.recordFailure(err)
	} else {
		p.metrics.Succeeded.Add(1)
	}
	p.callHook(hook, JobInfo{
		Index:    j.index,
		Attempt:  j.attempts,
		Err:      err,
		Duration: j.result.Duration,
	})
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
	if err != nil && ctx.Err() != nil && j.ctx.Err() == nil {
		return value, ctx.Err()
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
	if errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, ErrPanic) {
		return false
	}
	return true
}

func (p *Pool[T, R]) recordFailure(err error) {
	p.metrics.Failed.Add(1)
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		p.metrics.TimedOut.Add(1)
	case errors.Is(err, context.Canceled):
		p.metrics.Cancelled.Add(1)
	}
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
