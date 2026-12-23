package retry

import (
	"math"
	"time"
)

// Strategy decides how many times a job may run and how long to wait
// between attempts. Attempt numbers passed to NextDelay are 1-based and
// identify the attempt that just failed. The pool always runs a job at
// least once, even if Attempts returns less than 1.
type Strategy interface {
	Attempts() int
	NextDelay(attempt int) time.Duration
}

func normalizeAttempts(n int) int {
	if n < 1 {
		return 1
	}
	return n
}

func normalizeJitter(j float64) float64 {
	if j < 0 || math.IsNaN(j) {
		return 0
	}
	if j > 1 {
		return 1
	}
	return j
}
