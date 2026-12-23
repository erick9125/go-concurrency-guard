package retry

import (
	"math"
	"testing"
	"time"
)

func TestFixedBackoffDelayAndAttempts(t *testing.T) {
	b := FixedBackoff{MaxAttempts: 4, Delay: 25 * time.Millisecond}
	if got := b.Attempts(); got != 4 {
		t.Fatalf("Attempts() = %d, want 4", got)
	}
	if got := b.NextDelay(1); got != 25*time.Millisecond {
		t.Fatalf("NextDelay() = %s, want 25ms", got)
	}
}

func TestFixedBackoffDefaults(t *testing.T) {
	var b FixedBackoff
	if got := b.Attempts(); got != 1 {
		t.Fatalf("Attempts() = %d, want 1", got)
	}
	if got := b.NextDelay(1); got != defaultFixedDelay {
		t.Fatalf("NextDelay() = %s, want %s", got, defaultFixedDelay)
	}
}

func TestExponentialBackoffGrowsAndCaps(t *testing.T) {
	b := ExponentialBackoff{
		MaxAttempts:  5,
		InitialDelay: 10 * time.Millisecond,
		MaxDelay:     25 * time.Millisecond,
		Multiplier:   2,
	}
	if got := b.NextDelay(1); got != 10*time.Millisecond {
		t.Fatalf("attempt 1 delay = %s, want 10ms", got)
	}
	if got := b.NextDelay(2); got != 20*time.Millisecond {
		t.Fatalf("attempt 2 delay = %s, want 20ms", got)
	}
	if got := b.NextDelay(3); got != 25*time.Millisecond {
		t.Fatalf("attempt 3 delay = %s, want 25ms cap", got)
	}
}

func TestExponentialJitterRespectsMaxDelay(t *testing.T) {
	const samples = 2000
	b := ExponentialBackoff{InitialDelay: time.Second, MaxDelay: time.Second, Jitter: 0.5}

	atMax := 0
	for i := 0; i < samples; i++ {
		got := b.NextDelay(3)
		if got < 500*time.Millisecond || got > time.Second {
			t.Fatalf("delay %s outside [500ms, 1s]", got)
		}
		if got > 999*time.Millisecond {
			atMax++
		}
	}
	if atMax > samples/10 {
		t.Fatalf("%d of %d delays piled up at MaxDelay", atMax, samples)
	}
}

func TestNaNFallsBackToDefaults(t *testing.T) {
	b := ExponentialBackoff{
		InitialDelay: 10 * time.Millisecond,
		MaxDelay:     time.Second,
		Multiplier:   math.NaN(),
		Jitter:       math.NaN(),
	}
	if got := b.NextDelay(2); got != 20*time.Millisecond {
		t.Fatalf("NextDelay(2) = %s, want 20ms", got)
	}
}

func TestApplyJitterStaysInRange(t *testing.T) {
	delay := 100 * time.Millisecond
	jitter := 0.2
	min := time.Duration(float64(delay) * (1 - jitter))
	max := time.Duration(float64(delay) * (1 + jitter))

	for i := 0; i < 200; i++ {
		got := ApplyJitter(delay, jitter)
		if got < min || got > max {
			t.Fatalf("jittered delay %s outside [%s, %s]", got, min, max)
		}
	}
}

func TestApplyJitterZeroLeavesDelay(t *testing.T) {
	delay := 40 * time.Millisecond
	if got := ApplyJitter(delay, 0); got != delay {
		t.Fatalf("ApplyJitter = %s, want %s", got, delay)
	}
}
