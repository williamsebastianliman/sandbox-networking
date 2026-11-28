package mathx

import (
	"math"
	"testing"
)

// near reports whether a and b differ by at most 1e-12.
func near(a, b float64) bool { return math.Abs(a-b) <= 1e-12 }

// TestWrapAngle verifies wrapping into (-π, π] and shortest deltas.
func TestWrapAngle(t *testing.T) {
	cases := map[float64]float64{0: 0, math.Pi: math.Pi, -math.Pi: math.Pi, 3 * math.Pi: math.Pi, 2*math.Pi + 0.5: 0.5, -2*math.Pi - 0.5: -0.5}
	for in, want := range cases {
		if got := WrapAngle(in); !near(got, want) {
			t.Fatalf("WrapAngle(%v) = %v, want %v", in, got, want)
		}
	}
	deg := math.Pi / 180
	if d := AngleDelta(350*deg, 10*deg); !near(d, 20*deg) {
		t.Fatalf("delta %v", d/deg)
	}
}

// TestVectorsAndQuat verifies vector algebra, quaternion rotation and Hermite endpoints.
func TestVectorsAndQuat(t *testing.T) {
	a := Vec3{1, 2, 3}
	b := Vec3{4, 5, 6}
	if a.Dot(b) != 32 || a.Cross(b) != (Vec3{-3, 6, -3}) || a.Sub(b).Add(b) != a {
		t.Fatal("vec3 algebra")
	}
	if (Vec2{3, 4}).Length() != 5 {
		t.Fatal("vec2 length")
	}
	q := QuatFromAxisAngle(Vec3{Z: 1}, math.Pi/2)
	r := q.Rotate(Vec3{X: 1})
	if !near(r.X, 0) || !near(r.Y, 1) {
		t.Fatalf("rotate %+v", r)
	}
	qq := q.Mul(q).Rotate(Vec3{X: 1})
	if !near(qq.X, -1) || !near(qq.Y, 0) {
		t.Fatalf("composed rotate %+v", qq)
	}
	if Hermite(2, 5, 7, -3, 0) != 2 || Hermite(2, 5, 7, -3, 1) != 7 {
		t.Fatal("hermite endpoints")
	}
	if Clamp(5, 0, 1) != 1 || Clamp(-1, 0, 1) != 0 {
		t.Fatal("clamp")
	}
}
