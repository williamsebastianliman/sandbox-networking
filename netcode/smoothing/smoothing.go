// Package smoothing implements visual correction smoothing that is kept
// separate from simulation state. When reconciliation moves the simulated
// value, a Corrector keeps a presentation offset equal to the visual jump
// and decays it to zero, linearly over a duration or exponentially with a
// half-life. The offset is applied on top of the live simulated value in
// Present, so new local input stays responsive and the simulation is never
// modified. Values are manipulated through a Space; built-in spaces cover
// scalars, mathx vectors and wrap-aware angles. Not safe for concurrent use.
package smoothing

import (
	"fmt"
	"math"
	"time"

	"github.com/williamsebastianliman/sandbox-networking/netcode/mathx"
)

// Space defines the vector operations a smoothed type needs.
type Space[T any] interface {
	// Add returns a + b.
	Add(a, b T) T
	// Sub returns a - b.
	Sub(a, b T) T
	// Scale returns a scaled by s.
	Scale(a T, s float64) T
	// Length returns the magnitude of a.
	Length(a T) float64
}

// Scalar is the Space of float64 values.
type Scalar struct{}

// Add returns a + b.
func (Scalar) Add(a, b float64) float64 { return a + b }

// Sub returns a - b.
func (Scalar) Sub(a, b float64) float64 { return a - b }

// Scale returns a*s.
func (Scalar) Scale(a, s float64) float64 { return a * s }

// Length returns |a|.
func (Scalar) Length(a float64) float64 { return math.Abs(a) }

// Vec2Space is the Space of mathx.Vec2 values.
type Vec2Space struct{}

// Add returns a + b.
func (Vec2Space) Add(a, b mathx.Vec2) mathx.Vec2 { return a.Add(b) }

// Sub returns a - b.
func (Vec2Space) Sub(a, b mathx.Vec2) mathx.Vec2 { return a.Sub(b) }

// Scale returns a scaled by s.
func (Vec2Space) Scale(a mathx.Vec2, s float64) mathx.Vec2 { return a.Scale(s) }

// Length returns the Euclidean length of a.
func (Vec2Space) Length(a mathx.Vec2) float64 { return a.Length() }

// Vec3Space is the Space of mathx.Vec3 values.
type Vec3Space struct{}

// Add returns a + b.
func (Vec3Space) Add(a, b mathx.Vec3) mathx.Vec3 { return a.Add(b) }

// Sub returns a - b.
func (Vec3Space) Sub(a, b mathx.Vec3) mathx.Vec3 { return a.Sub(b) }

// Scale returns a scaled by s.
func (Vec3Space) Scale(a mathx.Vec3, s float64) mathx.Vec3 { return a.Scale(s) }

// Length returns the Euclidean length of a.
func (Vec3Space) Length(a mathx.Vec3) float64 { return a.Length() }

// Angle is the Space of angles in radians: differences take the shortest
// path and sums wrap to (-π, π].
type Angle struct{}

// Add returns a + b wrapped to (-π, π].
func (Angle) Add(a, b float64) float64 { return mathx.WrapAngle(a + b) }

// Sub returns the shortest signed rotation from b to a.
func (Angle) Sub(a, b float64) float64 { return mathx.AngleDelta(b, a) }

// Scale returns a*s.
func (Angle) Scale(a, s float64) float64 { return a * s }

// Length returns |a|.
func (Angle) Length(a float64) float64 { return math.Abs(a) }

// SpaceFuncs adapts functions to the Space interface for custom properties.
type SpaceFuncs[T any] struct {
	// AddFunc implements Add.
	AddFunc func(a, b T) T
	// SubFunc implements Sub.
	SubFunc func(a, b T) T
	// ScaleFunc implements Scale.
	ScaleFunc func(a T, s float64) T
	// LengthFunc implements Length.
	LengthFunc func(a T) float64
}

// Add returns AddFunc(a, b).
func (f SpaceFuncs[T]) Add(a, b T) T { return f.AddFunc(a, b) }

// Sub returns SubFunc(a, b).
func (f SpaceFuncs[T]) Sub(a, b T) T { return f.SubFunc(a, b) }

// Scale returns ScaleFunc(a, s).
func (f SpaceFuncs[T]) Scale(a T, s float64) T { return f.ScaleFunc(a, s) }

// Length returns LengthFunc(a).
func (f SpaceFuncs[T]) Length(a T) float64 { return f.LengthFunc(a) }

// Mode selects how the offset decays.
type Mode uint8

// Decay modes.
const (
	// Linear removes the offset at a constant rate over Duration.
	Linear Mode = iota
	// Exponential halves the offset every HalfLife.
	Exponential
)

// String returns the mode name.
func (m Mode) String() string {
	switch m {
	case Linear:
		return "linear"
	case Exponential:
		return "exponential"
	}
	return fmt.Sprintf("Mode(%d)", uint8(m))
}

// Config configures a Corrector. Zero fields select defaults.
type Config struct {
	// Mode selects the decay curve.
	Mode Mode
	// Duration is the linear decay time; default 100 ms.
	Duration time.Duration
	// HalfLife is the exponential half-life; default 50 ms.
	HalfLife time.Duration
	// Tolerance is the largest correction applied instantly without smoothing.
	Tolerance float64
	// SnapThreshold is the smallest correction applied instantly as a snap;
	// 0 disables snapping.
	SnapThreshold float64
	// Epsilon is the exponential offset magnitude below which the offset is
	// cleared; default max(Tolerance, 1e-6).
	Epsilon float64
}

// Stats reports corrector counters.
type Stats struct {
	// Corrections is the number of smoothed corrections.
	Corrections uint64
	// Ignored is the number of corrections within Tolerance.
	Ignored uint64
	// Snaps is the number of corrections at or above SnapThreshold.
	Snaps uint64
	// Teleports is the number of explicit teleports.
	Teleports uint64
	// LastCorrection is the magnitude of the latest correction.
	LastCorrection float64
	// MaxCorrection is the largest correction magnitude.
	MaxCorrection float64
	// Offset is the current offset magnitude.
	Offset float64
}

// Corrector keeps a decaying presentation offset for one value.
type Corrector[T any] struct {
	space     Space[T]
	cfg       Config
	offset    T
	initial   T
	remaining time.Duration
	active    bool
	stats     Stats
}

// New returns a Corrector over space configured by cfg with defaults applied.
func New[T any](space Space[T], cfg Config) *Corrector[T] {
	if cfg.Duration <= 0 {
		cfg.Duration = 100 * time.Millisecond
	}
	if cfg.HalfLife <= 0 {
		cfg.HalfLife = 50 * time.Millisecond
	}
	if !(cfg.Epsilon > 0) {
		cfg.Epsilon = math.Max(cfg.Tolerance, 1e-6)
	}
	return &Corrector[T]{space: space, cfg: cfg}
}

// Correct records that the presentation showed presented while the
// simulation has been corrected to corrected. The new offset is
// presented - corrected, so Present(corrected) initially equals presented;
// corrections within Tolerance or at least SnapThreshold clear the offset.
func (c *Corrector[T]) Correct(presented, corrected T) {
	off := c.space.Sub(presented, corrected)
	m := c.space.Length(off)
	c.stats.LastCorrection = m
	if m > c.stats.MaxCorrection {
		c.stats.MaxCorrection = m
	}
	switch {
	case m <= c.cfg.Tolerance:
		c.stats.Ignored++
		c.clear()
	case c.cfg.SnapThreshold > 0 && m >= c.cfg.SnapThreshold:
		c.stats.Snaps++
		c.clear()
	default:
		c.stats.Corrections++
		c.offset = off
		c.initial = off
		c.remaining = c.cfg.Duration
		c.active = true
	}
}

// CorrectSim records a simulation correction from oldSim to newSim, keeping
// the current presentation of oldSim continuous.
func (c *Corrector[T]) CorrectSim(oldSim, newSim T) { c.Correct(c.Present(oldSim), newSim) }

// Teleport clears the offset so the next presentation snaps to the simulation.
func (c *Corrector[T]) Teleport() {
	c.stats.Teleports++
	c.clear()
}

// clear removes the offset.
func (c *Corrector[T]) clear() {
	var zero T
	c.offset = zero
	c.initial = zero
	c.remaining = 0
	c.active = false
}

// Update decays the offset by elapsed time dt.
func (c *Corrector[T]) Update(dt time.Duration) {
	if !c.active || dt <= 0 {
		return
	}
	switch c.cfg.Mode {
	case Exponential:
		c.offset = c.space.Scale(c.offset, math.Exp2(-dt.Seconds()/c.cfg.HalfLife.Seconds()))
		if c.space.Length(c.offset) < c.cfg.Epsilon {
			c.clear()
		}
	default:
		c.remaining -= dt
		if c.remaining <= 0 {
			c.clear()
			return
		}
		c.offset = c.space.Scale(c.initial, float64(c.remaining)/float64(c.cfg.Duration))
	}
}

// Present returns the value to display for the live simulated value sim:
// sim plus the current offset. sim itself is not modified.
func (c *Corrector[T]) Present(sim T) T {
	if !c.active {
		return sim
	}
	return c.space.Add(sim, c.offset)
}

// Offset returns the current presentation offset.
func (c *Corrector[T]) Offset() T { return c.offset }

// Active reports whether a non-zero offset is being decayed.
func (c *Corrector[T]) Active() bool { return c.active }

// Stats returns the corrector counters.
func (c *Corrector[T]) Stats() Stats {
	s := c.stats
	if c.active {
		s.Offset = c.space.Length(c.offset)
	}
	return s
}
