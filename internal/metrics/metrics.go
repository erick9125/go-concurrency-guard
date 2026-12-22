package metrics

import "sync/atomic"

// Counters holds race-safe execution totals for a pool.
type Counters struct {
	Submitted atomic.Uint64
	Started   atomic.Uint64
	Succeeded atomic.Uint64
	Failed    atomic.Uint64
	Retried   atomic.Uint64
	TimedOut  atomic.Uint64
	Cancelled atomic.Uint64
	Panicked  atomic.Uint64
	Rejected  atomic.Uint64
	InFlight  atomic.Int64
}

type Snapshot struct {
	Submitted uint64
	Started   uint64
	Succeeded uint64
	Failed    uint64
	Retried   uint64
	TimedOut  uint64
	Cancelled uint64
	Panicked  uint64
	Rejected  uint64
	InFlight  int64
}

func (c *Counters) Snapshot() Snapshot {
	return Snapshot{
		Submitted: c.Submitted.Load(),
		Started:   c.Started.Load(),
		Succeeded: c.Succeeded.Load(),
		Failed:    c.Failed.Load(),
		Retried:   c.Retried.Load(),
		TimedOut:  c.TimedOut.Load(),
		Cancelled: c.Cancelled.Load(),
		Panicked:  c.Panicked.Load(),
		Rejected:  c.Rejected.Load(),
		InFlight:  c.InFlight.Load(),
	}
}
