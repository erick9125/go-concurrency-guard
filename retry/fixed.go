package retry

import "time"

const defaultFixedDelay = 100 * time.Millisecond

// FixedBackoff waits the same duration after every failed attempt.
// A Delay of zero or less falls back to 100ms, so a forgotten field cannot
// cause a tight retry loop.
type FixedBackoff struct {
	MaxAttempts int
	Delay       time.Duration
	Jitter      float64
}

func (b FixedBackoff) Attempts() int {
	return normalizeAttempts(b.MaxAttempts)
}

func (b FixedBackoff) NextDelay(attempt int) time.Duration {
	_ = attempt
	delay := b.Delay
	if delay <= 0 {
		delay = defaultFixedDelay
	}
	return ApplyJitter(delay, b.Jitter)
}
