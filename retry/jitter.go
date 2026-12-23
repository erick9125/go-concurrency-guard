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
	return randomBetween(float64(delay)-span, float64(delay)+span)
}

// jitterWithin is ApplyJitter with the range cut at limit. Narrowing the
// range, rather than clamping the result, keeps delays spread out instead of
// piling them up at limit.
func jitterWithin(delay time.Duration, jitter float64, limit time.Duration) time.Duration {
	if jitter == 0 {
		return delay
	}
	span := float64(delay) * jitter
	return randomBetween(float64(delay)-span, min(float64(delay)+span, float64(limit)))
}

func randomBetween(low, high float64) time.Duration {
	return time.Duration(low + rand.Float64()*(high-low))
}
