package smoothing

import (
	"math"
	"testing"
	"time"

	"github.com/williamsebastianliman/sandbox-networking/netcode/mathx"
)

// near reports whether a and b differ by at most 1e-9.
func near(a, b float64) bool { return math.Abs(a-b) <= 1e-9 }

// TestLinearCompletesAtDuration verifies linear decay is proportional and
// reaches exactly zero at the configured duration.
func TestLinearCompletesAtDuration(t *testing.T) {
	c := New[mathx.Vec3](Vec3Space{}, Config{Mode: Linear, Duration: 100 * time.Millisecond})
	presented := mathx.Vec3{X: 10}
	corrected := mathx.Vec3{X: 12, Y: 4}
	c.Correct(presented, corrected)
	if p := c.Present(corrected); p != presented {
		t.Fatalf("first presentation %+v, want %+v", p, presented)
	}
	c.Update(25 * time.Millisecond)
	if off := c.Offset(); !near(off.X, -1.5) || !near(off.Y, -3) {
		t.Fatalf("offset after 25%% = %+v", off)
	}
	c.Update(50 * time.Millisecond)
	if off := c.Offset(); !near(off.X, -0.5) || !near(off.Y, -1) {
		t.Fatalf("offset after 75%% = %+v", off)
	}
	c.Update(24 * time.Millisecond)
	if !c.Active() {
		t.Fatal("finished before duration")
	}
	c.Update(time.Millisecond)
	if c.Active() || c.Present(corrected) != corrected {
		t.Fatalf("offset remains at duration: %+v", c.Offset())
	}
	if st := c.Stats(); st.Corrections != 1 || !near(st.LastCorrection, math.Sqrt(20)) || st.Offset != 0 {
		t.Fatalf("stats %+v", st)
	}
}

// TestExponentialHalfLife verifies the offset halves every half-life and
// clears below epsilon.
func TestExponentialHalfLife(t *testing.T) {
	c := New[float64](Scalar{}, Config{Mode: Exponential, HalfLife: 50 * time.Millisecond, Epsilon: 0.01})
	c.Correct(8, 0)
	c.Update(50 * time.Millisecond)
	if !near(c.Offset(), 4) {
		t.Fatalf("after one half-life %v", c.Offset())
	}
	for i := 0; i < 5; i++ {
		c.Update(10 * time.Millisecond)
	}
	if !near(c.Offset(), 2) {
		t.Fatalf("after two half-lives in steps %v", c.Offset())
	}
	c.Update(500 * time.Millisecond)
	if c.Active() || c.Offset() != 0 {
		t.Fatalf("offset not cleared: %v", c.Offset())
	}
}

// TestToleranceSnapTeleport verifies tiny corrections are ignored, huge
// ones snap and teleport clears the offset.
func TestToleranceSnapTeleport(t *testing.T) {
	c := New[float64](Scalar{}, Config{Tolerance: 0.05, SnapThreshold: 5})
	c.Correct(1.0, 1.04)
	if c.Active() || c.Present(1.04) != 1.04 {
		t.Fatal("tiny correction smoothed")
	}
	c.Correct(0, 10)
	if c.Active() || c.Present(10) != 10 {
		t.Fatal("large correction not snapped")
	}
	c.Correct(0, 1)
	if !c.Active() {
		t.Fatal("medium correction not smoothed")
	}
	c.Teleport()
	if c.Active() || c.Present(1) != 1 {
		t.Fatal("teleport kept offset")
	}
	st := c.Stats()
	if st.Ignored != 1 || st.Snaps != 1 || st.Corrections != 1 || st.Teleports != 1 || st.MaxCorrection != 10 {
		t.Fatalf("stats %+v", st)
	}
}

// TestOffsetDoesNotAlterSim verifies the offset rides on top of the live
// simulation so new movement is presented immediately.
func TestOffsetDoesNotAlterSim(t *testing.T) {
	c := New[mathx.Vec2](Vec2Space{}, Config{Duration: 200 * time.Millisecond})
	oldSim := mathx.Vec2{X: 5}
	newSim := mathx.Vec2{X: 4}
	c.CorrectSim(oldSim, newSim)
	sim := newSim
	shown := c.Present(sim)
	if sim != newSim || shown != oldSim {
		t.Fatalf("sim %+v shown %+v", sim, shown)
	}
	sim = sim.Add(mathx.Vec2{Y: 2})
	c.Update(100 * time.Millisecond)
	shown = c.Present(sim)
	if !near(shown.X, 4.5) || !near(shown.Y, 2) || sim.X != 4 {
		t.Fatalf("live movement shown %+v sim %+v", shown, sim)
	}
	c.CorrectSim(sim, mathx.Vec2{X: 4, Y: 3})
	if p := c.Present(mathx.Vec2{X: 4, Y: 3}); !near(p.X, 4.5) || !near(p.Y, 2) {
		t.Fatalf("chained correction discontinuous %+v", p)
	}
}

// TestAngleSmoothing verifies angle corrections take the shortest path
// across the wrap boundary.
func TestAngleSmoothing(t *testing.T) {
	deg := math.Pi / 180
	c := New[float64](Angle{}, Config{Duration: 100 * time.Millisecond})
	c.Correct(350*deg, 10*deg)
	if off := c.Offset(); !near(off, -20*deg) {
		t.Fatalf("offset %v deg, want -20", off/deg)
	}
	c.Update(50 * time.Millisecond)
	if p := c.Present(10 * deg); !near(p, 0) {
		t.Fatalf("halfway presentation %v deg, want 0", p/deg)
	}
	custom := New[int](SpaceFuncs[int]{
		AddFunc:    func(a, b int) int { return a + b },
		SubFunc:    func(a, b int) int { return a - b },
		ScaleFunc:  func(a int, s float64) int { return int(math.Round(float64(a) * s)) },
		LengthFunc: func(a int) float64 { return math.Abs(float64(a)) },
	}, Config{Duration: 100 * time.Millisecond})
	custom.Correct(100, 60)
	custom.Update(50 * time.Millisecond)
	if p := custom.Present(60); p != 80 {
		t.Fatalf("custom property %d, want 80", p)
	}
}
