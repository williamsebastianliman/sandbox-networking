package timesync

import (
	"math"
	"math/rand"
	"sort"
	"testing"
	"time"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/protocol/clock"
)

const frame = 16 * time.Millisecond

// harness simulates a server clock and a network path for time-sync tests.
type harness struct {
	clk     *clock.Manual
	start   time.Time
	offset  float64
	drift   float64
	rng     *rand.Rand
	up      func() time.Duration
	down    func() time.Duration
	est     *Estimator
	pending []Sample
}

// newHarness returns a harness with constant one-way delays of rtt/2.
func newHarness(rtt time.Duration, offset, drift float64, cfg Config) *harness {
	clk := clock.NewManual(time.Time{})
	h := &harness{clk: clk, start: clk.Now(), offset: offset, drift: drift, rng: rand.New(rand.NewSource(42))}
	h.up = func() time.Duration { return rtt / 2 }
	h.down = func() time.Duration { return rtt / 2 }
	h.est = NewEstimator(cfg)
	return h
}

// serverTick returns the true fractional server tick at local time t.
func (h *harness) serverTick(t time.Time) float64 {
	return h.offset + t.Sub(h.start).Seconds()*60*(1+h.drift)
}

// step delivers arrived sync responses, sends a request when due and
// advances the clock by d.
func (h *harness) step(d time.Duration) {
	now := h.clk.Now()
	sort.Slice(h.pending, func(i, j int) bool { return h.pending[i].ClientReceive.Before(h.pending[j].ClientReceive) })
	for len(h.pending) > 0 && !h.pending[0].ClientReceive.After(now) {
		_ = h.est.AddSample(h.pending[0])
		h.pending = h.pending[1:]
	}
	if h.est.RequestDue(now) {
		up, down := h.up(), h.down()
		srv := h.serverTick(now.Add(up))
		h.pending = append(h.pending, Sample{ClientSend: now, ClientReceive: now.Add(up + down), ServerReceive: srv, ServerSend: srv})
		h.est.RequestSent(now)
	}
	h.clk.Advance(d)
}

// run steps the harness for total time d in frame increments, calling fn
// after each step when fn is not nil.
func (h *harness) run(d time.Duration, fn func()) {
	for el := time.Duration(0); el < d; el += frame {
		h.step(frame)
		if fn != nil {
			fn()
		}
	}
}

// tickError returns the estimated minus the true server tick now.
func (h *harness) tickError() float64 {
	now := h.clk.Now()
	return h.est.ServerTick(now) - h.serverTick(now)
}

// TestEstimatorConstantRTT verifies convergence for constant 100 ms and 200 ms RTT.
func TestEstimatorConstantRTT(t *testing.T) {
	for _, rtt := range []time.Duration{100 * time.Millisecond, 200 * time.Millisecond} {
		h := newHarness(rtt, 5000, 0, Config{})
		h.run(10*time.Second, nil)
		if e := h.tickError(); math.Abs(e) > 0.01 {
			t.Fatalf("rtt %v: tick error %v", rtt, e)
		}
		st := h.est.Stats()
		if absDur(st.RTT-rtt) > time.Microsecond || absDur(st.MinRTT-rtt) > time.Microsecond {
			t.Fatalf("rtt %v: srtt=%v min=%v", rtt, st.RTT, st.MinRTT)
		}
		if absDur(st.OneWay-rtt/2) > time.Microsecond {
			t.Fatalf("rtt %v: one-way %v", rtt, st.OneWay)
		}
		if st.RTTVar > 5*time.Millisecond {
			t.Fatalf("rtt %v: rttvar %v not converging", rtt, st.RTTVar)
		}
	}
}

// TestEstimatorHighJitter verifies the minimum-RTT filter keeps the
// estimate within one tick under 0-80 ms independent one-way jitter.
func TestEstimatorHighJitter(t *testing.T) {
	h := newHarness(0, 1234.5, 0, Config{Interval: 250 * time.Millisecond})
	h.up = func() time.Duration {
		return 40*time.Millisecond + time.Duration(h.rng.Int63n(int64(80*time.Millisecond)))
	}
	h.down = func() time.Duration {
		return 40*time.Millisecond + time.Duration(h.rng.Int63n(int64(80*time.Millisecond)))
	}
	worst := 0.0
	h.run(30*time.Second, nil)
	h.run(30*time.Second, func() { worst = math.Max(worst, math.Abs(h.tickError())) })
	if worst > 1.0 {
		t.Fatalf("worst tick error under jitter %v ticks", worst)
	}
	st := h.est.Stats()
	if st.RTTVar < 10*time.Millisecond {
		t.Fatalf("rttvar %v too small for high jitter", st.RTTVar)
	}
	if st.MinRTT > 105*time.Millisecond {
		t.Fatalf("min rtt %v", st.MinRTT)
	}
}

// TestEstimatorDrift verifies drift estimation and correction with a server
// clock running 0.2% fast and a large offset.
func TestEstimatorDrift(t *testing.T) {
	h := newHarness(100*time.Millisecond, 90000, 0.002, Config{})
	h.run(60*time.Second, nil)
	if d := h.est.Drift(); math.Abs(d-0.002) > 1e-4 {
		t.Fatalf("drift = %v, want 0.002", d)
	}
	worst := 0.0
	h.run(10*time.Second, func() { worst = math.Max(worst, math.Abs(h.tickError())) })
	if worst > 0.25 {
		t.Fatalf("worst tick error with drift %v", worst)
	}
}

// TestEstimatorResync verifies that a persistent server tick discontinuity
// resets the model after ResyncSamples outliers and that invalid samples are rejected.
func TestEstimatorResync(t *testing.T) {
	h := newHarness(100*time.Millisecond, 100, 0, Config{Interval: 200 * time.Millisecond})
	h.run(3*time.Second, nil)
	h.offset += 600
	h.run(2*time.Second, nil)
	st := h.est.Stats()
	if st.Resyncs != 1 || st.Outliers < 3 {
		t.Fatalf("resyncs=%d outliers=%d", st.Resyncs, st.Outliers)
	}
	if e := h.tickError(); math.Abs(e) > 0.01 {
		t.Fatalf("tick error after resync %v", e)
	}
	now := h.clk.Now()
	if err := h.est.AddSample(Sample{ClientSend: now, ClientReceive: now.Add(-time.Second)}); err != ErrInvalidSample {
		t.Fatalf("err = %v", err)
	}
	if err := h.est.AddSample(Sample{ClientSend: now, ClientReceive: now.Add(10 * time.Second), ServerReceive: 5}); err != ErrRTTTooLarge {
		t.Fatalf("err = %v", err)
	}
}

// predictRun drives a PredictionClock through the harness and checks tick
// contiguity, monotonic position and the bounded per-frame lead change.
type predictRun struct {
	t         *testing.T
	pc        *PredictionClock
	lastTick  sim.Tick
	lastPos   float64
	lastLead  float64
	frames    int
	maxStep   float64
	scaleOK   bool
	maxPerFrm int
}

// check validates frame f against the previous frame.
func (r *predictRun) check(f Frame) {
	r.t.Helper()
	if !r.pc.Started() {
		return
	}
	if f.Ticks > 0 && r.frames > 0 && f.First != r.lastTick+1 {
		r.t.Fatalf("tick skipped or repeated: first=%d last=%d", f.First, r.lastTick)
	}
	if r.frames > 0 && f.Position < r.lastPos {
		r.t.Fatalf("position moved backward %v -> %v", r.lastPos, f.Position)
	}
	if r.frames > 0 {
		r.maxStep = math.Max(r.maxStep, math.Abs(f.Lead-r.lastLead))
	}
	if f.Ticks > r.maxPerFrm {
		r.maxPerFrm = f.Ticks
	}
	r.lastTick = f.Tick
	r.lastPos = f.Position
	r.lastLead = f.Lead
	r.frames++
}

// TestPredictionLeadConstantRTT verifies the lead formula, convergence of
// the prediction position to server tick + lead and tick contiguity.
func TestPredictionLeadConstantRTT(t *testing.T) {
	cases := []struct {
		rtt  time.Duration
		lead float64
	}{{100 * time.Millisecond, 6}, {200 * time.Millisecond, 9}}
	for _, c := range cases {
		h := newHarness(c.rtt, 777, 0, Config{})
		pc := NewPredictionClock(h.est, PredictionConfig{})
		r := &predictRun{t: t, pc: pc}
		h.run(60*time.Second, func() { r.check(pc.Advance(h.clk.Now())) })
		if pc.TargetLead() != c.lead || pc.Lead() != c.lead {
			t.Fatalf("rtt %v: lead=%v target=%v want %v", c.rtt, pc.Lead(), pc.TargetLead(), c.lead)
		}
		now := h.clk.Now()
		if e := h.serverTick(now) + c.lead - pc.Position(); math.Abs(e) > 0.1 {
			t.Fatalf("rtt %v: prediction position error %v", c.rtt, e)
		}
		if s := pc.TimeScale(); math.Abs(s-1) > 0.01 {
			t.Fatalf("rtt %v: steady time scale %v", c.rtt, s)
		}
		total := pc.Stats().Ticks
		if uint64(pc.Tick())-uint64(r.lastTick) != 0 || total == 0 {
			t.Fatalf("tick accounting mismatch")
		}
	}
}

// TestPredictionLeadClampAndGradual verifies MinLead/MaxLead clamping and
// that a sudden RTT increase changes the lead gradually without skipping ticks.
func TestPredictionLeadClampAndGradual(t *testing.T) {
	h := newHarness(200*time.Millisecond, 50, 0, Config{})
	pc := NewPredictionClock(h.est, PredictionConfig{MaxLead: 8})
	h.run(30*time.Second, func() { pc.Advance(h.clk.Now()) })
	if pc.TargetLead() != 8 {
		t.Fatalf("clamped max lead = %v", pc.TargetLead())
	}
	h2 := newHarness(100*time.Millisecond, 50, 0, Config{})
	pc2 := NewPredictionClock(h2.est, PredictionConfig{MinLead: 10})
	h2.run(30*time.Second, func() { pc2.Advance(h2.clk.Now()) })
	if pc2.TargetLead() != 10 {
		t.Fatalf("clamped min lead = %v", pc2.TargetLead())
	}

	h3 := newHarness(100*time.Millisecond, 3000, 0, Config{})
	pc3 := NewPredictionClock(h3.est, PredictionConfig{})
	r := &predictRun{t: t, pc: pc3}
	h3.run(30*time.Second, func() { r.check(pc3.Advance(h3.clk.Now())) })
	r.maxStep = 0
	h3.up = func() time.Duration { return 250 * time.Millisecond }
	h3.down = func() time.Duration { return 250 * time.Millisecond }
	minScale, maxScale := 1.0, 1.0
	h3.run(30*time.Second, func() {
		f := pc3.Advance(h3.clk.Now())
		r.check(f)
		minScale = math.Min(minScale, f.TimeScale)
		maxScale = math.Max(maxScale, f.TimeScale)
	})
	limit := pc3.Config().LeadChangeRate*frame.Seconds() + 1e-9
	if r.maxStep > limit {
		t.Fatalf("lead changed %v in one frame, limit %v", r.maxStep, limit)
	}
	if pc3.Lead() < 20 {
		t.Fatalf("lead %v did not follow larger RTT", pc3.Lead())
	}
	if maxScale > 1.05+1e-9 || minScale < 0.95-1e-9 {
		t.Fatalf("time scale left bounds: [%v, %v]", minScale, maxScale)
	}
	if e := h3.serverTick(h3.clk.Now()) + pc3.Lead() - pc3.Position(); math.Abs(e) > 0.5 {
		t.Fatalf("position error after RTT change %v", e)
	}
}

// TestPredictionSlackFeedback verifies that server-reported command slack
// raises the lead when inputs arrive late and lowers it when far too early.
func TestPredictionSlackFeedback(t *testing.T) {
	h := newHarness(100*time.Millisecond, 0, 0, Config{})
	h.run(60*time.Second, nil)
	pc := NewPredictionClock(h.est, PredictionConfig{})
	base := pc.ComputeTargetLead()
	for i := 0; i < 40; i++ {
		pc.ReportCommandSlack(-1)
	}
	up := pc.ComputeTargetLead()
	if up <= base {
		t.Fatalf("late inputs did not raise lead: %v -> %v", base, up)
	}
	if adj := pc.Stats().SlackAdjust; adj > pc.Config().MaxSlackAdjust {
		t.Fatalf("slack adjust %v exceeds bound", adj)
	}
	for i := 0; i < 400; i++ {
		pc.ReportCommandSlack(9)
	}
	if down := pc.ComputeTargetLead(); down >= up || down != base {
		t.Fatalf("early inputs must remove only the added lead: base %v, raised %v, now %v", base, up, down)
	}
	pc2 := NewPredictionClock(h.est, PredictionConfig{})
	for i := 0; i < 40; i++ {
		pc2.ReportCommandSlack(9)
	}
	if down := pc2.ComputeTargetLead(); down != base {
		t.Fatalf("feedback lowered the lead below the latency target: %v -> %v", base, down)
	}
	pc3 := NewPredictionClock(h.est, PredictionConfig{})
	for i := 0; i < 40; i++ {
		pc3.ReportCommandSlack(2)
	}
	if pc3.ComputeTargetLead() != base {
		t.Fatal("in-band slack changed the lead")
	}
}

// TestPredictionHoldAndCatchUp verifies that a backward server time jump
// holds the timeline and a forward jump catches up without skipping ticks.
func TestPredictionHoldAndCatchUp(t *testing.T) {
	h := newHarness(100*time.Millisecond, 1000, 0, Config{Interval: 100 * time.Millisecond})
	pc := NewPredictionClock(h.est, PredictionConfig{})
	r := &predictRun{t: t, pc: pc}
	h.run(10*time.Second, func() { r.check(pc.Advance(h.clk.Now())) })
	h.offset -= 60
	h.run(3*time.Second, func() { r.check(pc.Advance(h.clk.Now())) })
	if pc.Stats().HoldFrames == 0 {
		t.Fatal("no hold frames after backward jump")
	}
	h.offset += 120
	h.run(10*time.Second, func() { r.check(pc.Advance(h.clk.Now())) })
	st := pc.Stats()
	if st.CatchUpFrames == 0 {
		t.Fatal("no catch-up frames after forward jump")
	}
	if r.maxPerFrm > pc.Config().MaxTicksPerFrame {
		t.Fatalf("frame ran %d ticks", r.maxPerFrm)
	}
	if e := h.serverTick(h.clk.Now()) + pc.Lead() - pc.Position(); math.Abs(e) > 0.5 {
		t.Fatalf("position error after recovery %v", e)
	}
}

// snapStream simulates server snapshots arriving over a network path.
type snapStream struct {
	arrivals []arrival
	next     int
}

// arrival is one snapshot delivery.
type arrival struct {
	tick sim.Tick
	at   time.Time
}

// newSnapStream generates 20 Hz snapshots for the harness server clock over
// local time [from, to) with per-snapshot delay and loss functions.
func newSnapStream(h *harness, from, to time.Duration, delay func() time.Duration, lost func() bool) *snapStream {
	s := &snapStream{}
	first := sim.Tick(math.Ceil(h.serverTick(h.start.Add(from))/3) * 3)
	for tk := first; ; tk += 3 {
		sec := (float64(tk) - h.offset) / (60 * (1 + h.drift))
		sent := h.start.Add(time.Duration(sec * float64(time.Second)))
		if sent.Sub(h.start) >= to {
			break
		}
		if lost != nil && lost() {
			continue
		}
		s.arrivals = append(s.arrivals, arrival{tick: tk, at: sent.Add(delay())})
	}
	sort.Slice(s.arrivals, func(i, j int) bool { return s.arrivals[i].at.Before(s.arrivals[j].at) })
	return s
}

// deliver feeds arrivals due by now to ic and returns the newest delivered tick.
func (s *snapStream) deliver(ic *InterpolationClock, now time.Time, newest *sim.Tick) {
	for s.next < len(s.arrivals) && !s.arrivals[s.next].at.After(now) {
		a := s.arrivals[s.next]
		ic.OnSnapshot(a.tick, a.at)
		if a.tick > *newest {
			*newest = a.tick
		}
		s.next++
	}
}

// interpRun tracks monotonicity, playback bounds and underruns.
type interpRun struct {
	t         *testing.T
	last      float64
	frames    int
	underruns int
	minRate   float64
	maxRate   float64
}

// check validates one Advance result.
func (r *interpRun) check(ic *InterpolationClock, pos float64, newest sim.Tick) {
	r.t.Helper()
	if r.frames > 0 && pos < r.last {
		r.t.Fatalf("interpolation tick moved backward %v -> %v", r.last, pos)
	}
	if pos > float64(newest) {
		r.underruns++
	}
	rate := ic.PlaybackRate()
	r.minRate = math.Min(r.minRate, rate)
	r.maxRate = math.Max(r.maxRate, rate)
	r.last = pos
	r.frames++
}

// TestInterpolationAdaptiveDelay verifies that the delay converges under a
// stable link, increases under jitter, decreases again when stable, grows
// with loss, keeps the playback rate within bounds and never moves backward.
func TestInterpolationAdaptiveDelay(t *testing.T) {
	h := newHarness(100*time.Millisecond, 2000, 0, Config{})
	jit := rand.New(rand.NewSource(9))
	stable := func() time.Duration { return 50 * time.Millisecond }
	jittery := func() time.Duration {
		return 50*time.Millisecond + time.Duration(jit.Int63n(int64(120*time.Millisecond)))
	}
	streams := []*snapStream{
		newSnapStream(h, 0, 20*time.Second, stable, nil),
		newSnapStream(h, 20*time.Second, 40*time.Second, jittery, nil),
		newSnapStream(h, 40*time.Second, 70*time.Second, stable, nil),
		newSnapStream(h, 70*time.Second, 100*time.Second, stable, func() bool { return jit.Float64() < 0.2 }),
	}
	ic := NewInterpolationClock(h.est, InterpolationConfig{})
	r := &interpRun{t: t, minRate: 1, maxRate: 1}
	var newest sim.Tick
	phase := func(d time.Duration, s *snapStream) {
		r.underruns, r.frames = 0, 1
		h.run(d, func() {
			now := h.clk.Now()
			s.deliver(ic, now, &newest)
			r.check(ic, ic.Advance(now), newest)
		})
	}
	h.run(2*time.Second, func() { streams[0].deliver(ic, h.clk.Now(), &newest) })
	phase(18*time.Second, streams[0])
	stableDelay := ic.Delay()
	if r.underruns != 0 {
		t.Fatalf("stable link underruns: %d", r.underruns)
	}
	if lag := ic.Stats().Lag; math.Abs(lag-stableDelay) > 0.2 {
		t.Fatalf("lag %v did not converge to delay %v", lag, stableDelay)
	}
	if stableDelay < 6 || stableDelay > 9 {
		t.Fatalf("stable delay %v ticks outside expected [6, 9]", stableDelay)
	}
	phase(20*time.Second, streams[1])
	jitterDelay := ic.Delay()
	if jitterDelay < stableDelay+3 {
		t.Fatalf("jitter delay %v not above stable %v", jitterDelay, stableDelay)
	}
	if float64(r.underruns)/float64(r.frames) > 0.03 {
		t.Fatalf("jitter underrun ratio %d/%d", r.underruns, r.frames)
	}
	phase(30*time.Second, streams[2])
	recovered := ic.Delay()
	if recovered > stableDelay+1 {
		t.Fatalf("delay %v did not decrease toward stable %v", recovered, stableDelay)
	}
	phase(30*time.Second, streams[3])
	lossDelay := ic.Delay()
	st := ic.Stats()
	if st.LossCover < 1 || lossDelay < stableDelay+3 {
		t.Fatalf("loss cover %d delay %v (stable %v) loss %v", st.LossCover, lossDelay, stableDelay, st.Loss)
	}
	t.Logf("delay ticks: stable=%.2f jitter=%.2f recovered=%.2f loss=%.2f (cover %d, loss %.2f), rate [%.3f, %.3f]",
		stableDelay, jitterDelay, recovered, lossDelay, st.LossCover, st.Loss, r.minRate, r.maxRate)
	if r.minRate < 0.9-1e-9 || r.maxRate > 1.1+1e-9 {
		t.Fatalf("playback rate left [0.9, 1.1]: [%v, %v]", r.minRate, r.maxRate)
	}
	if st.Snaps != 0 || st.HoldFrames != 0 {
		t.Fatalf("unexpected snaps=%d holds=%d", st.Snaps, st.HoldFrames)
	}
}

// TestInterpolationDiscontinuities verifies the forward snap and the
// no-backward hold for large server clock discontinuities, and underrun boost.
func TestInterpolationDiscontinuities(t *testing.T) {
	h := newHarness(100*time.Millisecond, 500, 0, Config{Interval: 100 * time.Millisecond})
	ic := NewInterpolationClock(h.est, InterpolationConfig{})
	r := &interpRun{t: t, minRate: 1, maxRate: 1}
	var newest sim.Tick
	h.run(5*time.Second, func() { r.check(ic, ic.Advance(h.clk.Now()), newest) })
	h.offset += 300
	h.run(2*time.Second, func() { r.check(ic, ic.Advance(h.clk.Now()), newest) })
	if ic.Stats().Snaps != 1 {
		t.Fatalf("forward snaps = %d, want 1", ic.Stats().Snaps)
	}
	h.offset -= 300
	h.run(2*time.Second, func() { r.check(ic, ic.Advance(h.clk.Now()), newest) })
	if ic.Stats().HoldFrames == 0 {
		t.Fatal("backward discontinuity did not hold")
	}
	before := ic.ComputeTargetDelay()
	ic.ReportUnderrun()
	if after := ic.ComputeTargetDelay(); after-before < 1.49 {
		t.Fatalf("underrun boost %v -> %v", before, after)
	}
}

// absDur returns the absolute value of d.
func absDur(d time.Duration) time.Duration {
	if d < 0 {
		return -d
	}
	return d
}
