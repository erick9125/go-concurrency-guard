package retry

import (
	"math/rand/v2"
	"time"
)

// ApplyJitter spreads delay across [delay*(1-jitter), delay*(1+jitter)].
// jitter is clamped to [0, 1]. A non-positive delay is returned unchanged.
func ApplyJitter(delay time.Duration, jitter float64) time.Duration {
	if delay <= 0 {
		return delay
	}
	jitter = normalizeJitter(jitter)
	if jitter == 0 {
		return delay
	}

	span := float64(delay) * jitter
	min := float64(delay) - span
	if min < 0 {
		min = 0
	}
	return time.Duration(min + rand.Float64()*(2*span))
}
