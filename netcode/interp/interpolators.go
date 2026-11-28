// Package interp implements snapshot interpolation for remote entities: a
// bounded, ordered, tick-indexed snapshot buffer with duplicate, late and
// out-of-order handling, sampling at fractional render ticks, built-in
// interpolators (scalar, vectors, wrap-aware angles, quaternion slerp,
// discrete step, Hermite), spawn/despawn/teleport discontinuities, underrun
// policies with capped extrapolation and a recovery blend, and a
// multi-entity container. Shared vector types live in package mathx. None
// of the types are safe for concurrent use.
package interp

import (
	"github.com/williamsebastianliman/sandbox-networking/netcode/mathx"
)

// Interpolator blends a toward b at fraction alpha in [0, 1].
type Interpolator[T any] func(a, b T, alpha float64) T

// SpanInterpolator blends a toward b at fraction alpha, given the time span
// in seconds between the two snapshots; used for Hermite curves.
type SpanInterpolator[T any] func(a, b T, alpha, span float64) T

// Extrapolator predicts a value ahead ticks past the newest snapshot of
// history (ascending by tick, at least one element); dt is the tick length
// in seconds.
type Extrapolator[T any] func(history []Snapshot[T], ahead, dt float64) T

// Lerp linearly interpolates scalars.
func Lerp(a, b, alpha float64) float64 { return mathx.Lerp(a, b, alpha) }

// LerpVec2 linearly interpolates two-dimensional vectors.
func LerpVec2(a, b mathx.Vec2, alpha float64) mathx.Vec2 { return a.Lerp(b, alpha) }

// LerpVec3 linearly interpolates three-dimensional vectors.
func LerpVec3(a, b mathx.Vec3, alpha float64) mathx.Vec3 { return a.Lerp(b, alpha) }

// LerpAngle interpolates angles in radians along the shortest path, wrapping
// through ±π, and returns a result in (-π, π].
func LerpAngle(a, b, alpha float64) float64 { return mathx.LerpAngle(a, b, alpha) }

// SlerpQuat spherically interpolates rotations along the shortest arc,
// falling back to normalized lerp for nearly identical rotations.
func SlerpQuat(a, b mathx.Quat, alpha float64) mathx.Quat { return a.Slerp(b, alpha) }

// NlerpQuat interpolates rotations by normalized lerp along the shortest arc.
func NlerpQuat(a, b mathx.Quat, alpha float64) mathx.Quat { return a.Nlerp(b, alpha) }

// Step returns a while alpha < 1 and b at alpha ≥ 1; use it for discrete
// values such as counts or states that must never be fractional.
func Step[T any](a, b T, alpha float64) T {
	if alpha < 1 {
		return a
	}
	return b
}

// PosVel2 is a two-dimensional position with velocity in units per second.
type PosVel2 struct {
	// Pos is the position.
	Pos mathx.Vec2
	// Vel is the velocity.
	Vel mathx.Vec2
}

// PosVel3 is a three-dimensional position with velocity in units per second.
type PosVel3 struct {
	// Pos is the position.
	Pos mathx.Vec3
	// Vel is the velocity.
	Vel mathx.Vec3
}

// HermitePosVel2 interpolates position with a cubic Hermite curve using the
// snapshot velocities over span seconds, and velocity linearly.
func HermitePosVel2(a, b PosVel2, alpha, span float64) PosVel2 {
	return PosVel2{Pos: mathx.HermiteVec2(a.Pos, a.Vel, b.Pos, b.Vel, alpha, span), Vel: a.Vel.Lerp(b.Vel, alpha)}
}

// HermitePosVel3 interpolates position with a cubic Hermite curve using the
// snapshot velocities over span seconds, and velocity linearly.
func HermitePosVel3(a, b PosVel3, alpha, span float64) PosVel3 {
	return PosVel3{Pos: mathx.HermiteVec3(a.Pos, a.Vel, b.Pos, b.Vel, alpha, span), Vel: a.Vel.Lerp(b.Vel, alpha)}
}

// HermiteWith returns a SpanInterpolator for any T whose position and
// velocity are read by get; set returns base with the interpolated position
// stored, where base is a for alpha < 1 and b otherwise.
func HermiteWith[T any](get func(T) (pos, vel mathx.Vec3), set func(base T, pos mathx.Vec3) T) SpanInterpolator[T] {
	return func(a, b T, alpha, span float64) T {
		pa, va := get(a)
		pb, vb := get(b)
		return set(Step(a, b, alpha), mathx.HermiteVec3(pa, va, pb, vb, alpha, span))
	}
}

// VelocityExtrapolator returns an Extrapolator that advances the newest
// snapshot's position by its own velocity; get reads position and velocity
// (per second) and set stores the extrapolated position.
func VelocityExtrapolator[T any](get func(T) (pos, vel mathx.Vec3), set func(base T, pos mathx.Vec3) T) Extrapolator[T] {
	return func(h []Snapshot[T], ahead, dt float64) T {
		last := h[len(h)-1].Value
		p, v := get(last)
		return set(last, p.Add(v.Scale(ahead*dt)))
	}
}

// ExtrapolatePosVel3 advances the newest PosVel3 snapshot by its velocity.
func ExtrapolatePosVel3(h []Snapshot[PosVel3], ahead, dt float64) PosVel3 {
	last := h[len(h)-1].Value
	return PosVel3{Pos: last.Pos.Add(last.Vel.Scale(ahead * dt)), Vel: last.Vel}
}

// ExtrapolateLinear returns an Extrapolator that continues the motion
// between the two newest snapshots (finite difference) using sub, add and
// scale; with a single snapshot it holds the value.
func ExtrapolateLinear[T any](sub func(a, b T) T, add func(a, b T) T, scale func(a T, s float64) T) Extrapolator[T] {
	return func(h []Snapshot[T], ahead, dt float64) T {
		n := len(h)
		last := h[n-1]
		if n < 2 || last.Flags&(FlagTeleport|FlagSpawn) != 0 {
			return last.Value
		}
		prev := h[n-2]
		span := float64(last.Tick - prev.Tick)
		return add(last.Value, scale(sub(last.Value, prev.Value), ahead/span))
	}
}

// ExtrapolateFloat continues scalar motion between the two newest snapshots.
var ExtrapolateFloat = ExtrapolateLinear(
	func(a, b float64) float64 { return a - b },
	func(a, b float64) float64 { return a + b },
	func(a, s float64) float64 { return a * s },
)

// ExtrapolateVec2 continues two-dimensional motion between the two newest snapshots.
var ExtrapolateVec2 = ExtrapolateLinear(
	func(a, b mathx.Vec2) mathx.Vec2 { return a.Sub(b) },
	func(a, b mathx.Vec2) mathx.Vec2 { return a.Add(b) },
	func(a mathx.Vec2, s float64) mathx.Vec2 { return a.Scale(s) },
)

// ExtrapolateVec3 continues three-dimensional motion between the two newest snapshots.
var ExtrapolateVec3 = ExtrapolateLinear(
	func(a, b mathx.Vec3) mathx.Vec3 { return a.Sub(b) },
	func(a, b mathx.Vec3) mathx.Vec3 { return a.Add(b) },
	func(a mathx.Vec3, s float64) mathx.Vec3 { return a.Scale(s) },
)
