// Package tick implements fixed-timestep scheduling: a drift-free
// accumulator with bounded catch-up and overrun statistics, exact rational
// rates, time-based periodic schedules and tick-count rate dividers that
// decouple simulation, input-send and snapshot-send frequencies, and a
// real-time runner driven by an injectable clock.
package tick

import (
	"math"
	"math/bits"
	"time"
)

// rateDenominator is the fixed-point scale used to convert floating-point
// frequencies into exact fractions.
const rateDenominator = 1_000_000

// Rate is an exact rational frequency in hertz (num/den). The zero value is
// an invalid rate.
type Rate struct {
	num uint64
	den uint64
}

// NewRate converts hz into an exact rational rate with microhertz
// resolution and returns it; non-positive, non-finite or absurdly large
// values return the zero Rate.
func NewRate(hz float64) Rate {
	if !(hz > 0) || math.IsInf(hz, 0) || hz > 1e9 {
		return Rate{}
	}
	num := uint64(math.Round(hz * rateDenominator))
	if num == 0 {
		return Rate{}
	}
	return RateFraction(num, rateDenominator)
}

// RateFraction returns the rate num/den hertz reduced to lowest terms; a zero
// numerator or denominator returns the zero Rate.
func RateFraction(num, den uint64) Rate {
	if num == 0 || den == 0 {
		return Rate{}
	}
	g := gcd(num, den)
	return Rate{num: num / g, den: den / g}
}

// gcd returns the greatest common divisor of a and b.
func gcd(a, b uint64) uint64 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// IsZero reports whether r is the invalid zero rate.
func (r Rate) IsZero() bool { return r.num == 0 || r.den == 0 }

// Hz returns the frequency in hertz.
func (r Rate) Hz() float64 {
	if r.IsZero() {
		return 0
	}
	return float64(r.num) / float64(r.den)
}

// Period returns the nominal period rounded to the nearest nanosecond.
func (r Rate) Period() time.Duration {
	if r.IsZero() {
		return 0
	}
	return time.Duration(math.Round(float64(r.den) * 1e9 / float64(r.num)))
}

// Seconds returns the period in seconds.
func (r Rate) Seconds() float64 {
	if r.IsZero() {
		return 0
	}
	return float64(r.den) / float64(r.num)
}

// Count returns the number of whole periods contained in d, floor(d*hz);
// non-positive d returns 0.
func (r Rate) Count(d time.Duration) uint64 {
	if d <= 0 || r.IsZero() {
		return 0
	}
	hi, lo := bits.Mul64(uint64(d), r.num)
	div := r.den * uint64(time.Second)
	if hi >= div {
		return math.MaxUint64
	}
	q, _ := bits.Div64(hi, lo, div)
	return q
}

// At returns the earliest elapsed duration at which Count reaches n,
// ceil(n/hz) in nanoseconds, saturating at the maximum duration.
func (r Rate) At(n uint64) time.Duration {
	if n == 0 || r.IsZero() {
		return 0
	}
	hi, lo := bits.Mul64(n, r.den*uint64(time.Second))
	if hi >= r.num {
		return time.Duration(math.MaxInt64)
	}
	q, rem := bits.Div64(hi, lo, r.num)
	if rem != 0 {
		q++
	}
	if q > math.MaxInt64 {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(q)
}

// Divide returns the ratio r/base as a reduced fraction (num, den), or (0, 1)
// when either rate is zero.
func (r Rate) Divide(base Rate) (num, den uint64) {
	if r.IsZero() || base.IsZero() {
		return 0, 1
	}
	g1 := gcd(r.num, base.num)
	g2 := gcd(r.den, base.den)
	num = (r.num / g1) * (base.den / g2)
	den = (r.den / g2) * (base.num / g1)
	g := gcd(num, den)
	return num / g, den / g
}
