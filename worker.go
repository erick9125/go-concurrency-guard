package guard

import (
	"context"
	"errors"
	"time"
)

func (p *Pool[T, R]) worker() {
	defer p.workerWG.Done()
	for {
		select {
		case j := <-p.queue.Recv():
			p.runJob(j)
			p.jobsWG.Done()
		case <-p.stopWorkers:
			return
		}
	}
}

func (p *Pool[T, R]) runJob(j *job[T, R]) {
	started := time.Now()
	p.metrics.Started.Add(1)
	p.metrics.InFlight.Add(1)
	defer p.metrics.InFlight.Add(-1)
	defer func() {
		if j.cancel != nil {
			j.cancel()
		}
	}()

	p.callHook(p.cfg.hooks.OnStart, JobInfo{Index: j.index, Attempt: 1})

	var zero R
	maxAttempts := 1
	if p.cfg.retry != nil {
		maxAttempts = p.cfg.retry.Attempts()
	}

	var (
		value    R
		lastErr  error
		attempts int
	)

	for attempts < maxAttempts {
		if err := j.ctx.Err(); err != nil {
			lastErr = err
			break
		}

		attempts++
		value, lastErr = p.invoke(j)
		if lastErr == nil {
			result := Result[T, R]{
				Index:    j.index,
				Input:    j.value,
				Value:    value,
				Attempts: attempts,
				Duration: time.Since(started),
			}
			p.metrics.Succeeded.Add(1)
			p.callHook(p.cfg.hooks.OnSuccess, JobInfo{
				Index:    j.index,
				Attempt:  attempts,
				Duration: result.Duration,
			})
			j.future.complete(result)
			return
		}

		if attempts >= maxAttempts || !p.retryable(lastErr, j.ctx) {
			break
		}

		delay := p.cfg.retry.NextDelay(attempts)
		p.metrics.Retried.Add(1)
		p.callHook(p.cfg.hooks.OnRetry, JobInfo{
			Index:   j.index,
			Attempt: attempts,
			Err:     lastErr,
		})
		if err := sleep(j.ctx, delay); err != nil {
			lastErr = err
			break
		}
	}

	if lastErr == nil {
		lastErr = j.ctx.Err()
	}

	result := Result[T, R]{
		Index:    j.index,
		Input:    j.value,
		Value:    zero,
		Err:      lastErr,
		Attempts: attempts,
		Duration: time.Since(started),
	}
	p.recordFailure(lastErr)
	p.callHook(p.cfg.hooks.OnFailure, JobInfo{
		Index:    j.index,
		Attempt:  attempts,
		Err:      lastErr,
		Duration: result.Duration,
	})
	j.future.complete(result)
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
