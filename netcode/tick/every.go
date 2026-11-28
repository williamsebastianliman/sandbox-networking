package tick

import (
	"math"
	"math/bits"
	"time"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
)

// Every is a drift-free time-based periodic schedule, such as a 20 Hz
// snapshot send, independent of the simulation rate.
type Every struct {
	s     *Scheduler
	fired uint64
}

// NewEvery returns a schedule firing hz times per second (invalid hz selects
// DefaultRate). maxBurst bounds the firings reported by one Advance; excess
// firings are coalesced. Values below 1 select 1.
func NewEvery(hz float64, maxBurst int) *Every {
	if maxBurst < 1 {
		maxBurst = 1
	}
	return &Every{s: New(Config{Rate: hz, MaxStepsPerUpdate: maxBurst, SlowFrame: time.Duration(math.MaxInt64)})}
}

// Advance adds elapsed time and returns how many firings became due.
func (e *Every) Advance(elapsed time.Duration) int {
	n := e.s.Advance(elapsed)
	e.fired += uint64(n)
	return n
}

// Fired returns the total number of firings.
func (e *Every) Fired() uint64 { return e.fired }

// Coalesced returns the number of firings dropped by the burst limit.
func (e *Every) Coalesced() uint64 { return e.s.stats.DroppedTicks }

// Rate returns the schedule frequency.
func (e *Every) Rate() Rate { return e.s.rate }

// UntilNext returns the time remaining until the next firing.
func (e *Every) UntilNext() time.Duration { return e.s.UntilNext() }

// Divider derives another frequency from base tick numbers, firing exactly
// floor(t*hz/baseHz) times in ticks 1..t, so non-integer ratios such as 25 Hz
// from 60 Hz stay exact. The zero value never fires.
type Divider struct {
	num uint64
	den uint64
}

// NewDivider returns a Divider producing hz firings per second from ticks of
// a baseHz clock; invalid rates return a Divider that never fires.
func NewDivider(baseHz, hz float64) Divider {
	b, r := NewRate(baseHz), NewRate(hz)
	if b.IsZero() || r.IsZero() {
		return Divider{}
	}
	num, den := r.Divide(b)
	return Divider{num: num, den: den}
}

// Ratio returns the firings per base tick as a reduced fraction.
func (d Divider) Ratio() (num, den uint64) { return d.num, d.den }

// Total returns the number of firings in ticks 1 through t, saturating on
// overflow.
func (d Divider) Total(t sim.Tick) uint64 {
	if d.den == 0 {
		return 0
	}
	hi, lo := bits.Mul64(uint64(t), d.num)
	if hi >= d.den {
		return math.MaxUint64
	}
	q, _ := bits.Div64(hi, lo, d.den)
	return q
}

// Count returns how many firings occur at base tick t; tick 0 never fires.
func (d Divider) Count(t sim.Tick) int {
	if t == 0 {
		return 0
	}
	return int(d.Total(t) - d.Total(t-1))
}

// Due reports whether at least one firing occurs at base tick t.
func (d Divider) Due(t sim.Tick) bool { return d.Count(t) > 0 }
