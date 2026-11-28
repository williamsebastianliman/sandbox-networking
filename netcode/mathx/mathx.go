// Package mathx provides the small vector, quaternion and angle helpers shared
// by the interpolation and smoothing packages.
package mathx

import "math"

// Vec2 is a two-dimensional vector.
type Vec2 struct {
	// X is the horizontal component.
	X float64
	// Y is the vertical component.
	Y float64
}

// Add returns v + o.
func (v Vec2) Add(o Vec2) Vec2 { return Vec2{v.X + o.X, v.Y + o.Y} }

// Sub returns v - o.
func (v Vec2) Sub(o Vec2) Vec2 { return Vec2{v.X - o.X, v.Y - o.Y} }

// Scale returns v multiplied by s.
func (v Vec2) Scale(s float64) Vec2 { return Vec2{v.X * s, v.Y * s} }

// Dot returns the dot product of v and o.
func (v Vec2) Dot(o Vec2) float64 { return v.X*o.X + v.Y*o.Y }

// Length returns the Euclidean length of v.
func (v Vec2) Length() float64 { return math.Hypot(v.X, v.Y) }

// Lerp returns the linear interpolation from v to o at fraction t.
func (v Vec2) Lerp(o Vec2, t float64) Vec2 {
	return Vec2{Lerp(v.X, o.X, t), Lerp(v.Y, o.Y, t)}
}

// Vec3 is a three-dimensional vector.
type Vec3 struct {
	// X is the first component.
	X float64
	// Y is the second component.
	Y float64
	// Z is the third component.
	Z float64
}

// Add returns v + o.
func (v Vec3) Add(o Vec3) Vec3 { return Vec3{v.X + o.X, v.Y + o.Y, v.Z + o.Z} }

// Sub returns v - o.
func (v Vec3) Sub(o Vec3) Vec3 { return Vec3{v.X - o.X, v.Y - o.Y, v.Z - o.Z} }

// Scale returns v multiplied by s.
func (v Vec3) Scale(s float64) Vec3 { return Vec3{v.X * s, v.Y * s, v.Z * s} }

// Dot returns the dot product of v and o.
func (v Vec3) Dot(o Vec3) float64 { return v.X*o.X + v.Y*o.Y + v.Z*o.Z }

// Cross returns the cross product v × o.
func (v Vec3) Cross(o Vec3) Vec3 {
	return Vec3{v.Y*o.Z - v.Z*o.Y, v.Z*o.X - v.X*o.Z, v.X*o.Y - v.Y*o.X}
}

// Length returns the Euclidean length of v.
func (v Vec3) Length() float64 { return math.Sqrt(v.Dot(v)) }

// Normalize returns v scaled to unit length, or the zero vector when v is zero.
func (v Vec3) Normalize() Vec3 {
	l := v.Length()
	if l == 0 {
		return Vec3{}
	}
	return v.Scale(1 / l)
}

// Lerp returns the linear interpolation from v to o at fraction t.
func (v Vec3) Lerp(o Vec3, t float64) Vec3 {
	return Vec3{Lerp(v.X, o.X, t), Lerp(v.Y, o.Y, t), Lerp(v.Z, o.Z, t)}
}

// Quat is a rotation quaternion with vector part (X, Y, Z) and scalar part W.
type Quat struct {
	// X is the first vector component.
	X float64
	// Y is the second vector component.
	Y float64
	// Z is the third vector component.
	Z float64
	// W is the scalar component.
	W float64
}

// IdentityQuat returns the identity rotation.
func IdentityQuat() Quat { return Quat{W: 1} }

// QuatFromAxisAngle returns the rotation of angle radians around axis.
func QuatFromAxisAngle(axis Vec3, angle float64) Quat {
	a := axis.Normalize()
	s, c := math.Sincos(angle / 2)
	return Quat{a.X * s, a.Y * s, a.Z * s, c}
}

// Dot returns the four-dimensional dot product of q and o.
func (q Quat) Dot(o Quat) float64 { return q.X*o.X + q.Y*o.Y + q.Z*o.Z + q.W*o.W }

// Neg returns -q, which represents the same rotation.
func (q Quat) Neg() Quat { return Quat{-q.X, -q.Y, -q.Z, -q.W} }

// Length returns the four-dimensional norm of q.
func (q Quat) Length() float64 { return math.Sqrt(q.Dot(q)) }

// Normalize returns q scaled to unit length, or the identity when q is zero.
func (q Quat) Normalize() Quat {
	l := q.Length()
	if l == 0 {
		return IdentityQuat()
	}
	return Quat{q.X / l, q.Y / l, q.Z / l, q.W / l}
}

// Mul returns the Hamilton product q·o, the rotation o followed by q.
func (q Quat) Mul(o Quat) Quat {
	return Quat{
		X: q.W*o.X + q.X*o.W + q.Y*o.Z - q.Z*o.Y,
		Y: q.W*o.Y - q.X*o.Z + q.Y*o.W + q.Z*o.X,
		Z: q.W*o.Z + q.X*o.Y - q.Y*o.X + q.Z*o.W,
		W: q.W*o.W - q.X*o.X - q.Y*o.Y - q.Z*o.Z,
	}
}

// Rotate returns v rotated by the unit quaternion q.
func (q Quat) Rotate(v Vec3) Vec3 {
	u := Vec3{q.X, q.Y, q.Z}
	t := u.Cross(v).Scale(2)
	return v.Add(t.Scale(q.W)).Add(u.Cross(t))
}

// AngleTo returns the rotation angle in radians between unit quaternions q and o.
func (q Quat) AngleTo(o Quat) float64 {
	d := math.Abs(q.Dot(o))
	if d > 1 {
		d = 1
	}
	return 2 * math.Acos(d)
}

// nlerpThreshold is the dot product above which Slerp falls back to Nlerp.
const nlerpThreshold = 0.9995

// Nlerp returns the normalized linear interpolation from q to o at fraction t
// along the shortest arc.
func (q Quat) Nlerp(o Quat, t float64) Quat {
	if q.Dot(o) < 0 {
		o = o.Neg()
	}
	return Quat{
		Lerp(q.X, o.X, t), Lerp(q.Y, o.Y, t), Lerp(q.Z, o.Z, t), Lerp(q.W, o.W, t),
	}.Normalize()
}

// Slerp returns the spherical linear interpolation from q to o at fraction t
// along the shortest arc. Inputs are normalized; nearly parallel inputs use Nlerp.
func (q Quat) Slerp(o Quat, t float64) Quat {
	q = q.Normalize()
	o = o.Normalize()
	d := q.Dot(o)
	if d < 0 {
		o = o.Neg()
		d = -d
	}
	if d > nlerpThreshold {
		return q.Nlerp(o, t)
	}
	theta := math.Acos(d)
	sinTheta := math.Sin(theta)
	wa := math.Sin((1-t)*theta) / sinTheta
	wb := math.Sin(t*theta) / sinTheta
	return Quat{
		q.X*wa + o.X*wb, q.Y*wa + o.Y*wb, q.Z*wa + o.Z*wb, q.W*wa + o.W*wb,
	}.Normalize()
}

// Lerp returns a + (b-a)*t.
func Lerp(a, b, t float64) float64 { return a + (b-a)*t }

// Clamp returns v limited to the closed interval [lo, hi].
func Clamp(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// WrapAngle returns angle a in radians wrapped to the interval (-π, π].
func WrapAngle(a float64) float64 {
	a = math.Mod(a, 2*math.Pi)
	if a <= -math.Pi {
		a += 2 * math.Pi
	} else if a > math.Pi {
		a -= 2 * math.Pi
	}
	return a
}

// AngleDelta returns the shortest signed rotation in radians from a to b.
func AngleDelta(a, b float64) float64 { return WrapAngle(b - a) }

// LerpAngle interpolates from angle a to angle b (radians) at fraction t
// along the shortest path and returns the result wrapped to (-π, π].
func LerpAngle(a, b, t float64) float64 { return WrapAngle(a + AngleDelta(a, b)*t) }

// Hermite evaluates the cubic Hermite spline between p0 and p1 with
// tangents m0 and m1 (already scaled to the segment) at fraction t.
func Hermite(p0, m0, p1, m1, t float64) float64 {
	t2 := t * t
	t3 := t2 * t
	h00 := 2*t3 - 3*t2 + 1
	h10 := t3 - 2*t2 + t
	h01 := -2*t3 + 3*t2
	h11 := t3 - t2
	return h00*p0 + h10*m0 + h01*p1 + h11*m1
}

// HermiteVec2 evaluates a Hermite spline between positions p0 and p1 with
// velocities v0 and v1 over a segment of span seconds at fraction t.
func HermiteVec2(p0, v0, p1, v1 Vec2, t, span float64) Vec2 {
	return Vec2{
		Hermite(p0.X, v0.X*span, p1.X, v1.X*span, t),
		Hermite(p0.Y, v0.Y*span, p1.Y, v1.Y*span, t),
	}
}

// HermiteVec3 evaluates a Hermite spline between positions p0 and p1 with
// velocities v0 and v1 over a segment of span seconds at fraction t.
func HermiteVec3(p0, v0, p1, v1 Vec3, t, span float64) Vec3 {
	return Vec3{
		Hermite(p0.X, v0.X*span, p1.X, v1.X*span, t),
		Hermite(p0.Y, v0.Y*span, p1.Y, v1.Y*span, t),
		Hermite(p0.Z, v0.Z*span, p1.Z, v1.Z*span, t),
	}
}
