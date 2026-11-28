package interp

import (
	"math"
	"testing"
	"time"

	"github.com/williamsebastianliman/sandbox-networking/netcode/mathx"
	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
)

// near reports whether a and b differ by at most 1e-9.
func near(a, b float64) bool { return math.Abs(a-b) <= 1e-9 }

// floatBuffer returns a scalar buffer with linear interpolation.
func floatBuffer(cfg Config[float64]) *Buffer[float64] {
	if cfg.Interpolate == nil {
		cfg.Interpolate = Lerp
	}
	return NewBuffer(cfg)
}

// TestFractionalAlpha verifies exact alpha and value at fractional render ticks.
func TestFractionalAlpha(t *testing.T) {
	b := floatBuffer(Config[float64]{})
	b.Add(Snapshot[float64]{Tick: 30, Value: 0})
	b.Add(Snapshot[float64]{Tick: 33, Value: 3})
	v, info := b.Sample(31.5)
	if info.Alpha != 0.5 || v != 1.5 || !info.Interpolated || info.From != 30 || info.To != 33 {
		t.Fatalf("v=%v info=%+v", v, info)
	}
	v, info = b.Sample(32.25)
	if info.Alpha != 0.75 || v != 2.25 {
		t.Fatalf("v=%v alpha=%v", v, info.Alpha)
	}
	v, info = b.Sample(33)
	if v != 3 || info.Underrun || info.Interpolated {
		t.Fatalf("exact newest v=%v info=%+v", v, info)
	}
}

// TestOutOfOrderDuplicatesLate verifies ordered insertion of out-of-order
// snapshots, duplicate rejection (first wins) and late rejection.
func TestOutOfOrderDuplicatesLate(t *testing.T) {
	b := floatBuffer(Config[float64]{})
	for _, s := range []Snapshot[float64]{{Tick: 36, Value: 36}, {Tick: 30, Value: 30}, {Tick: 33, Value: 33}} {
		if r := b.Add(s); r != Added {
			t.Fatalf("add %d = %v", s.Tick, r)
		}
	}
	snaps := b.Snapshots()
	if snaps[0].Tick != 30 || snaps[1].Tick != 33 || snaps[2].Tick != 36 {
		t.Fatalf("order %+v", snaps)
	}
	if r := b.Add(Snapshot[float64]{Tick: 33, Value: -1}); r != DuplicateTick {
		t.Fatalf("duplicate = %v", r)
	}
	if v, _ := b.Sample(34.5); v != 34.5 {
		t.Fatalf("sample = %v", v)
	}
	if r := b.Add(Snapshot[float64]{Tick: 31, Value: 31}); r != LateSnapshot {
		t.Fatalf("late = %v", r)
	}
	if r := b.Add(Snapshot[float64]{Tick: 35, Value: 35}); r != Added {
		t.Fatalf("useful late-arriving snapshot = %v", r)
	}
	if v, info := b.Sample(35.5); v != 35.5 || info.From != 35 {
		t.Fatalf("sample after insert v=%v info=%+v", v, info)
	}
	st := b.Stats()
	if st.Duplicates != 1 || st.Late != 1 || st.Added != 4 {
		t.Fatalf("stats %+v", st)
	}
}

// TestCapacity verifies the snapshot limit evicts the oldest and drops
// snapshots older than everything in a full buffer.
func TestCapacity(t *testing.T) {
	b := floatBuffer(Config[float64]{Capacity: 4})
	for tk := sim.Tick(1); tk <= 5; tk++ {
		b.Add(Snapshot[float64]{Tick: tk * 3, Value: float64(tk)})
	}
	if b.Len() != 4 || b.Snapshots()[0].Tick != 6 {
		t.Fatalf("len %d first %d", b.Len(), b.Snapshots()[0].Tick)
	}
	if r := b.Add(Snapshot[float64]{Tick: 1}); r != Dropped {
		t.Fatalf("older than all = %v", r)
	}
	if b.Stats().Overflow != 2 {
		t.Fatalf("overflow %d", b.Stats().Overflow)
	}
}

// TestUnderrunExtrapolationCapAndRecovery verifies velocity extrapolation
// on underrun, the MaxExtrapolation cap followed by freezing, and the
// recovery blend back to interpolation.
func TestUnderrunExtrapolationCapAndRecovery(t *testing.T) {
	b := floatBuffer(Config[float64]{
		Underrun:         Extrapolate,
		Extrapolate:      ExtrapolateFloat,
		MaxExtrapolation: 100 * time.Millisecond,
		RecoveryBlend:    100 * time.Millisecond,
	})
	b.Add(Snapshot[float64]{Tick: 0, Value: 0})
	b.Add(Snapshot[float64]{Tick: 3, Value: 3})
	v, info := b.Sample(5)
	if !info.Underrun || !info.Extrapolated || !near(v, 5) || info.Frozen {
		t.Fatalf("extrapolated v=%v info=%+v", v, info)
	}
	v, info = b.Sample(9)
	if !near(v, 9) || info.Ahead != 6 {
		t.Fatalf("at cap v=%v info=%+v", v, info)
	}
	v, info = b.Sample(12)
	if !near(v, 9) || !info.Frozen || info.Ahead != 6 {
		t.Fatalf("frozen v=%v info=%+v", v, info)
	}
	st := b.Stats()
	if st.Underruns != 1 || st.MaxExtrapolation != 100*time.Millisecond {
		t.Fatalf("stats %+v", st)
	}
	if st.ExtrapolationTime != 4*time.Second/60 || st.FrozenTime != 3*time.Second/60 {
		t.Fatalf("extrapolation %v frozen %v", st.ExtrapolationTime, st.FrozenTime)
	}

	r := floatBuffer(Config[float64]{Underrun: Extrapolate, Extrapolate: ExtrapolateFloat, RecoveryBlend: 100 * time.Millisecond})
	r.Add(Snapshot[float64]{Tick: 0, Value: 0})
	r.Add(Snapshot[float64]{Tick: 3, Value: 3})
	if v, _ := r.Sample(5); !near(v, 5) {
		t.Fatalf("extrapolated %v", v)
	}
	r.Add(Snapshot[float64]{Tick: 6, Value: 4})
	r.Add(Snapshot[float64]{Tick: 9, Value: 5})
	r.Add(Snapshot[float64]{Tick: 12, Value: 6})
	v, info = r.Sample(5.5)
	if !info.Recovering || !near(v, 5) {
		t.Fatalf("recovery start v=%v info=%+v", v, info)
	}
	v, info = r.Sample(8.5)
	want := Lerp(5, 4+2.5/3, 0.5)
	if !info.Recovering || !near(v, want) {
		t.Fatalf("recovery mid v=%v want %v", v, want)
	}
	v, info = r.Sample(11.5)
	if info.Recovering || !near(v, 5+2.5/3) {
		t.Fatalf("recovery end v=%v info=%+v", v, info)
	}
	if r.Stats().Recoveries != 1 {
		t.Fatalf("recoveries %d", r.Stats().Recoveries)
	}

	f := floatBuffer(Config[float64]{Underrun: Freeze})
	f.Add(Snapshot[float64]{Tick: 0, Value: 0})
	f.Add(Snapshot[float64]{Tick: 3, Value: 3})
	if v, info := f.Sample(7); v != 3 || !info.Frozen || !info.Underrun {
		t.Fatalf("freeze policy v=%v info=%+v", v, info)
	}
}

// TestAngleWraparound verifies 350° to 10° interpolates through 0°.
func TestAngleWraparound(t *testing.T) {
	deg := math.Pi / 180
	b := NewBuffer(Config[float64]{Interpolate: LerpAngle})
	b.Add(Snapshot[float64]{Tick: 0, Value: 350 * deg})
	b.Add(Snapshot[float64]{Tick: 4, Value: 10 * deg})
	v, _ := b.Sample(2)
	if math.Abs(v) > 1e-12 {
		t.Fatalf("midpoint = %v deg, want 0", v/deg)
	}
	v, _ = b.Sample(1)
	if math.Abs(v/deg-(-5)) > 1e-9 {
		t.Fatalf("quarter = %v deg, want -5", v/deg)
	}
	v, _ = b.Sample(3)
	if math.Abs(v/deg-5) > 1e-9 {
		t.Fatalf("three quarters = %v deg, want 5", v/deg)
	}
	if got := LerpAngle(10*deg, 350*deg, 0.5); math.Abs(got) > 1e-12 {
		t.Fatalf("reverse midpoint %v", got/deg)
	}
}

// TestQuaternionSlerp verifies slerp midpoints, shortest arc and the nlerp fallback.
func TestQuaternionSlerp(t *testing.T) {
	z := mathx.Vec3{Z: 1}
	a := mathx.IdentityQuat()
	b := mathx.QuatFromAxisAngle(z, math.Pi/2)
	b2 := NewBuffer(Config[mathx.Quat]{Interpolate: SlerpQuat})
	b2.Add(Snapshot[mathx.Quat]{Tick: 0, Value: a})
	b2.Add(Snapshot[mathx.Quat]{Tick: 2, Value: b})
	q, _ := b2.Sample(1)
	want := mathx.QuatFromAxisAngle(z, math.Pi/4)
	if q.AngleTo(want) > 1e-9 || !near(q.Length(), 1) {
		t.Fatalf("slerp midpoint %+v want %+v", q, want)
	}
	r := q.Rotate(mathx.Vec3{X: 1})
	if !near(r.X, math.Sqrt2/2) || !near(r.Y, math.Sqrt2/2) || !near(r.Z, 0) {
		t.Fatalf("rotated %+v", r)
	}
	q3 := SlerpQuat(a, b, 1.0/3)
	if math.Abs(q3.AngleTo(a)-math.Pi/6) > 1e-9 {
		t.Fatalf("slerp third angle %v", q3.AngleTo(a))
	}
	qn := SlerpQuat(a, b.Neg(), 0.5)
	if qn.AngleTo(want) > 1e-9 {
		t.Fatalf("shortest arc not taken: %+v", qn)
	}
	tiny := mathx.QuatFromAxisAngle(z, 1e-4)
	if m := SlerpQuat(a, tiny, 0.5); math.Abs(m.AngleTo(a)-0.5e-4) > 1e-9 || !near(m.Length(), 1) {
		t.Fatalf("nlerp fallback %+v", m)
	}
}

// TestDiscreteNeverFractional verifies discrete values switch only at the
// next snapshot and are never fractional.
func TestDiscreteNeverFractional(t *testing.T) {
	b := NewBuffer(Config[int]{})
	b.Add(Snapshot[int]{Tick: 0, Value: 5})
	b.Add(Snapshot[int]{Tick: 10, Value: 6})
	for r := 0.0; r < 10; r += 0.37 {
		if v, _ := b.Sample(r); v != 5 {
			t.Fatalf("inventory at %v = %d", r, v)
		}
	}
	if v, _ := b.Sample(10); v != 6 {
		t.Fatalf("inventory at 10 = %d", v)
	}
	if Step("a", "b", 0.999) != "a" || Step("a", "b", 1) != "b" {
		t.Fatal("step helper")
	}
}

// TestHermite verifies Hermite interpolation reproduces constant-velocity
// motion and uses velocities for curved motion.
func TestHermite(t *testing.T) {
	b := NewBuffer(Config[PosVel3]{Span: HermitePosVel3})
	v := mathx.Vec3{X: 60}
	b.Add(Snapshot[PosVel3]{Tick: 0, Value: PosVel3{Vel: v}})
	b.Add(Snapshot[PosVel3]{Tick: 3, Value: PosVel3{Pos: mathx.Vec3{X: 3}, Vel: v}})
	p, _ := b.Sample(1)
	if !near(p.Pos.X, 1) {
		t.Fatalf("constant velocity hermite %v", p.Pos.X)
	}
	curve := HermitePosVel3(PosVel3{Vel: mathx.Vec3{Y: 10}}, PosVel3{Pos: mathx.Vec3{X: 1}, Vel: mathx.Vec3{X: 10}}, 0.5, 0.1)
	if !near(curve.Pos.X, 0.5-0.125) || !near(curve.Pos.Y, 0.125) {
		t.Fatalf("curve %+v", curve.Pos)
	}
	type ent struct {
		P, V mathx.Vec3
		HP   int
	}
	get := func(e ent) (mathx.Vec3, mathx.Vec3) { return e.P, e.V }
	set := func(e ent, p mathx.Vec3) ent { e.P = p; return e }
	h := HermiteWith(get, set)
	m := h(ent{V: v, HP: 10}, ent{P: mathx.Vec3{X: 3}, V: v, HP: 7}, 1.0/3, 0.05)
	if !near(m.P.X, 1) || m.HP != 10 {
		t.Fatalf("hermite with %+v", m)
	}
	ex := VelocityExtrapolator(get, set)
	e := ex([]Snapshot[ent]{{Tick: 3, Value: ent{P: mathx.Vec3{X: 3}, V: v}}}, 2, 1.0/60)
	if !near(e.P.X, 5) {
		t.Fatalf("velocity extrapolation %v", e.P.X)
	}
	pv := ExtrapolatePosVel3([]Snapshot[PosVel3]{{Value: PosVel3{Vel: v}}}, 6, 1.0/60)
	if !near(pv.Pos.X, 6) {
		t.Fatalf("posvel extrapolation %v", pv.Pos.X)
	}
}

// TestDiscontinuities verifies teleport, spawn and despawn handling.
func TestDiscontinuities(t *testing.T) {
	b := floatBuffer(Config[float64]{})
	b.Add(Snapshot[float64]{Tick: 0, Value: 0})
	b.Add(Snapshot[float64]{Tick: 3, Value: 3})
	b.Add(Snapshot[float64]{Tick: 6, Value: 100, Flags: FlagTeleport})
	b.Add(Snapshot[float64]{Tick: 9, Value: 103})
	if v, info := b.Sample(4.5); v != 3 || !info.Held || info.Interpolated {
		t.Fatalf("across teleport v=%v info=%+v", v, info)
	}
	if v, _ := b.Sample(6); v != 100 {
		t.Fatalf("at teleport %v", v)
	}
	if v, _ := b.Sample(7.5); v != 101.5 {
		t.Fatalf("after teleport %v", v)
	}

	s := floatBuffer(Config[float64]{})
	s.Add(Snapshot[float64]{Tick: 10, Value: 1, Flags: FlagSpawn})
	s.Add(Snapshot[float64]{Tick: 13, Value: 4})
	if _, info := s.Sample(8); info.Visible || !info.Valid {
		t.Fatalf("before spawn %+v", info)
	}
	if r := s.Add(Snapshot[float64]{Tick: 7, Value: -5}); r != LateSnapshot {
		t.Fatalf("pre-spawn data = %v", r)
	}
	if v, info := s.Sample(11); !info.Visible || v != 2 {
		t.Fatalf("after spawn v=%v info=%+v", v, info)
	}

	e := NewEntityBuffers(Config[float64]{Interpolate: Lerp}, 2)
	e.Add(1, Snapshot[float64]{Tick: 0, Value: 0})
	e.Add(1, Snapshot[float64]{Tick: 3, Value: 3})
	e.Add(1, Snapshot[float64]{Tick: 6, Value: 6, Flags: FlagDespawn})
	e.Add(2, Snapshot[float64]{Tick: 0, Value: 10})
	if r := e.Add(3, Snapshot[float64]{Tick: 0}); r != Dropped {
		t.Fatalf("entity limit = %v", r)
	}
	if v, info, _ := e.Sample(1, 4.5); v != 3 || !info.Held || !info.Visible {
		t.Fatalf("before despawn v=%v info=%+v", v, info)
	}
	seen := map[sim.EntityID]SampleInfo{}
	e.SampleAll(6, func(id sim.EntityID, v float64, info SampleInfo) { seen[id] = info })
	if !seen[1].Despawned || seen[1].Visible || seen[2].Despawned {
		t.Fatalf("despawn infos %+v", seen)
	}
	if e.Len() != 1 || e.Get(1) != nil {
		t.Fatalf("despawned entity not removed: %d", e.Len())
	}
	if st := e.Stats(); st.Added != 4 || st.Overflow != 1 {
		t.Fatalf("aggregate stats %+v", st)
	}
}

// BenchmarkSample measures sampling a 32-snapshot Vec3 buffer while the
// render tick advances and new snapshots arrive.
func BenchmarkSample(b *testing.B) {
	buf := NewBuffer(Config[mathx.Vec3]{Interpolate: LerpVec3, Capacity: 32})
	next := sim.Tick(0)
	for ; next < 90; next += 3 {
		buf.Add(Snapshot[mathx.Vec3]{Tick: next, Value: mathx.Vec3{X: float64(next)}})
	}
	render := 10.0
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		render += 0.25
		if float64(next) < render+60 {
			buf.Add(Snapshot[mathx.Vec3]{Tick: next, Value: mathx.Vec3{X: float64(next)}})
			next += 3
		}
		if v, _ := buf.Sample(render); math.Abs(v.X-render) > 1e-6 {
			b.Fatalf("sample %v at %v", v.X, render)
		}
	}
}
