package retry

import (
	"math"
	"time"
)

const (
	defaultInitialDelay = 100 * time.Millisecond
	defaultMaxDelay     = 2 * time.Second
	defaultMultiplier   = 2.0
)

// ExponentialBackoff grows the wait after each failed attempt.
// Zero values fall back to 100ms initial delay, multiplier 2, 2s cap,
// and no jitter. MaxDelay also bounds the delay after jitter.
type ExponentialBackoff struct {
	MaxAttempts  int
	InitialDelay time.Duration
	MaxDelay     time.Duration
	Multiplier   float64
	Jitter       float64
}

func (b ExponentialBackoff) Attempts() int {
	return normalizeAttempts(b.MaxAttempts)
}

func (b ExponentialBackoff) NextDelay(attempt int) time.Duration {
	b = b.normalized()
	if attempt < 1 {
		attempt = 1
	}

	delay := float64(b.InitialDelay)
	for i := 1; i < attempt; i++ {
		delay *= b.Multiplier
		if delay >= float64(b.MaxDelay) {
			delay = float64(b.MaxDelay)
			break
		}
	}

	d := time.Duration(delay)
	if d > b.MaxDelay {
		d = b.MaxDelay
	}
	return jitterWithin(d, b.Jitter, b.MaxDelay)
}

func (b ExponentialBackoff) normalized() ExponentialBackoff {
	if b.InitialDelay <= 0 {
		b.InitialDelay = defaultInitialDelay
	}
	if b.MaxDelay <= 0 {
		b.MaxDelay = defaultMaxDelay
	}
	if b.MaxDelay < b.InitialDelay {
		b.MaxDelay = b.InitialDelay
	}
	if b.Multiplier < 1 || math.IsNaN(b.Multiplier) {
		b.Multiplier = defaultMultiplier
	}
	b.Jitter = normalizeJitter(b.Jitter)
	return b
}
