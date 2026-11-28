package prediction

import (
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
)

// body is the test entity state.
type body struct {
	X     float64
	V     float64
	Jumps int
}

// cmd is the test input.
type cmd struct {
	Move float64
}

// world is the test world view: a conveyor speed added to movement.
type world struct {
	Conveyor float64
}

// effectJump is the effect kind emitted by a jump event.
const effectJump = 1

// counter counts simulation steps by phase.
type counter struct {
	steps map[sim.Phase]int
	ticks []sim.Tick
	views []float64
}

// newCounter returns an empty step counter.
func newCounter() *counter { return &counter{steps: map[sim.Phase]int{}} }

// simulation returns the deterministic test simulation recording into c.
func (c *counter) simulation() sim.Simulation[body, cmd] {
	return sim.SimulationFunc[body, cmd](func(ctx *sim.Context, s body, in cmd, evs []sim.Event) body {
		c.steps[ctx.Phase]++
		if ctx.Phase == sim.PhaseReplay {
			c.ticks = append(c.ticks, ctx.Tick)
		}
		conv := 0.0
		if w, ok := ctx.WorldView.(world); ok {
			conv = w.Conveyor
			if ctx.Phase == sim.PhaseReplay {
				c.views = append(c.views, conv)
			}
		}
		s.V = in.Move
		s.X += (s.V + conv) * ctx.DT
		for _, e := range evs {
			if e.Kind == 1 {
				s.Jumps++
				ctx.Emit(effectJump, nil)
			}
		}
		return s
	})
}

// ops compares bodies by absolute position difference plus jump mismatch.
var ops = sim.StateOps[body]{Error: func(p, a body) float64 {
	d := math.Abs(p.X - a.X)
	if p.Jumps != a.Jumps {
		d += 1000
	}
	return d
}}

// authoritative runs the server-side simulation from s over ticks
// [from, to] with inputs, events and world views, returning states by tick.
func authoritative(simu sim.Simulation[body, cmd], s body, from, to sim.Tick, input func(sim.Tick) cmd, events func(sim.Tick) []sim.Event, view func(sim.Tick) any) map[sim.Tick]body {
	out := map[sim.Tick]body{}
	for t := from; t <= to; t++ {
		ctx := sim.Context{Tick: t, DT: 1.0 / 60, Phase: sim.PhaseAuthoritative, WorldView: view(t)}
		s = simu.Step(&ctx, s, input(t), events(t))
		out[t] = s
	}
	return out
}

// inputs returns the deterministic test input for tick t.
func inputs(t sim.Tick) cmd { return cmd{Move: float64(int(t)%5) - 2} }

// jumpAt returns a jump event at tick 7 only.
func jumpAt(t sim.Tick) []sim.Event {
	if t == 7 {
		return []sim.Event{{ID: 1, Kind: 1, Tick: 7}}
	}
	return nil
}

// noView returns no world view.
func noView(sim.Tick) any { return nil }

// TestPredictionMatch verifies a correct prediction reconciles as Match
// without replay and prunes history.
func TestPredictionMatch(t *testing.T) {
	c := newCounter()
	var effects []sim.Effect
	p, err := New(Config[body, cmd]{Sim: c.simulation(), Ops: ops, Tolerance: 1e-9, OnEffect: func(e sim.Effect) { effects = append(effects, e) }}, 0, body{})
	if err != nil {
		t.Fatal(err)
	}
	for tk := sim.Tick(1); tk <= 10; tk++ {
		if _, _, err := p.Predict(tk, inputs(tk), jumpAt(tk)); err != nil {
			t.Fatal(err)
		}
	}
	if len(effects) != 1 || effects[0].Tick != 7 || effects[0].Kind != effectJump {
		t.Fatalf("predict effects %+v", effects)
	}
	srv := authoritative(newCounter().simulation(), body{}, 1, 10, inputs, jumpAt, noView)
	r := p.Reconcile(5, srv[5])
	if r.Outcome != Match || r.ReplayedTicks != 0 || r.Error != 0 {
		t.Fatalf("result %+v", r)
	}
	if p.HistoryLen() != 5 || p.LastReconciled() != 5 {
		t.Fatalf("history len %d last %d", p.HistoryLen(), p.LastReconciled())
	}
	if _, ok := p.StateAt(5); ok {
		t.Fatal("reconciled tick still in history")
	}
	if p.State() != srv[10] {
		t.Fatalf("state %+v, want %+v", p.State(), srv[10])
	}
	if c.steps[sim.PhaseReplay] != 0 {
		t.Fatal("match replayed")
	}
	if _, _, err := p.Predict(12, cmd{}, nil); !errors.Is(err, ErrTickOrder) {
		t.Fatalf("skipped tick err = %v", err)
	}
	if r := p.Reconcile(5, srv[5]); r.Outcome != Stale {
		t.Fatalf("repeat = %v", r.Outcome)
	}
	if r := p.Reconcile(3, srv[3]); r.Outcome != Stale {
		t.Fatalf("older = %v", r.Outcome)
	}
}

// TestPredictionCorrection verifies that a misprediction is corrected by
// rollback and replay, the result equals the server-replayed state exactly,
// the replay count is exact and replay emits no effects.
func TestPredictionCorrection(t *testing.T) {
	c := newCounter()
	var effects []sim.Effect
	p, _ := New(Config[body, cmd]{Sim: c.simulation(), Ops: ops, Tolerance: 1e-6, OnEffect: func(e sim.Effect) { effects = append(effects, e) }}, 0, body{})
	for tk := sim.Tick(1); tk <= 12; tk++ {
		p.Predict(tk, inputs(tk), jumpAt(tk))
	}
	serverInput := func(tk sim.Tick) cmd {
		if tk == 3 {
			return cmd{Move: 10}
		}
		return inputs(tk)
	}
	srvSim := newCounter().simulation()
	srv := authoritative(srvSim, body{}, 1, 12, serverInput, jumpAt, noView)
	predicted4, _ := p.StateAt(4)
	prev := p.State()
	r := p.Reconcile(4, srv[4])
	if r.Outcome != Corrected {
		t.Fatalf("outcome %v", r.Outcome)
	}
	if r.ReplayedTicks != 8 || c.steps[sim.PhaseReplay] != 8 {
		t.Fatalf("replayed %d (%d steps), want 8", r.ReplayedTicks, c.steps[sim.PhaseReplay])
	}
	if fmt.Sprint(c.ticks) != "[5 6 7 8 9 10 11 12]" {
		t.Fatalf("replayed ticks %v", c.ticks)
	}
	if want := math.Abs(predicted4.X - srv[4].X); r.Error != want {
		t.Fatalf("error %v, want %v", r.Error, want)
	}
	if r.Previous != prev || r.Current != srv[12] || p.State() != srv[12] {
		t.Fatalf("current %+v, want %+v (prev %+v)", p.State(), srv[12], r.Previous)
	}
	for tk := sim.Tick(5); tk <= 12; tk++ {
		if s, _ := p.StateAt(tk); s != srv[tk] {
			t.Fatalf("history tick %d = %+v, want %+v", tk, s, srv[tk])
		}
	}
	if len(effects) != 1 {
		t.Fatalf("effects emitted during replay: %+v", effects)
	}
	if p.State().Jumps != 1 {
		t.Fatalf("jump executed %d times", p.State().Jumps)
	}
	if r := p.Reconcile(8, srv[8]); r.Outcome != Match {
		t.Fatalf("after correction outcome %v", r.Outcome)
	}
	p.Predict(13, inputs(13), nil)
	st := p.Stats()
	if st.Corrections != 1 || st.Matches != 1 || st.ReplayedTicks != 8 || st.Predictions != 13 || st.Effects != 1 {
		t.Fatalf("stats %+v", st)
	}
}

// TestPredictionHardResync verifies hard resync when the history for the
// snapshot tick is gone and when the rollback limit is exceeded.
func TestPredictionHardResync(t *testing.T) {
	c := newCounter()
	p, _ := New(Config[body, cmd]{Sim: c.simulation(), Ops: ops, HistoryCapacity: 16}, 0, body{})
	for tk := sim.Tick(1); tk <= 40; tk++ {
		p.Predict(tk, inputs(tk), nil)
	}
	auth := body{X: 123}
	r := p.Reconcile(5, auth)
	if r.Outcome != HardResync || r.Reason != ResyncHistoryMissing {
		t.Fatalf("result %v %v", r.Outcome, r.Reason)
	}
	if p.State() != auth || p.Tick() != 40 || p.HistoryLen() != 0 {
		t.Fatalf("state %+v tick %d hist %d", p.State(), p.Tick(), p.HistoryLen())
	}
	if c.steps[sim.PhaseReplay] != 0 {
		t.Fatal("hard resync replayed")
	}
	if r := p.Reconcile(30, auth); r.Outcome != Stale {
		t.Fatalf("snapshot older than resync point = %v", r.Outcome)
	}
	if _, _, err := p.Predict(41, cmd{}, nil); err != nil {
		t.Fatal(err)
	}
	q, _ := New(Config[body, cmd]{Sim: c.simulation(), Ops: ops, HistoryCapacity: 64, MaxRollbackTicks: 10}, 0, body{})
	for tk := sim.Tick(1); tk <= 30; tk++ {
		q.Predict(tk, inputs(tk), nil)
	}
	if r := q.Reconcile(15, body{X: -1}); r.Outcome != HardResync || r.Reason != ResyncMaxRollback {
		t.Fatalf("max rollback result %v %v", r.Outcome, r.Reason)
	}
}

// TestPredictionFastForward verifies a snapshot ahead of the prediction is adopted.
func TestPredictionFastForward(t *testing.T) {
	p, _ := New(Config[body, cmd]{Sim: newCounter().simulation(), Ops: ops}, 0, body{})
	p.Predict(1, cmd{}, nil)
	r := p.Reconcile(9, body{X: 9})
	if r.Outcome != FastForward || p.Tick() != 9 || p.State().X != 9 {
		t.Fatalf("result %+v", r)
	}
	if _, _, err := p.Predict(10, cmd{}, nil); err != nil {
		t.Fatal(err)
	}
}

// timeline is a test WorldTimeline with switchable availability and a
// conveyor change at tick 6.
type timeline struct {
	available bool
	begins    int
	ends      int
	views     []sim.Tick
}

// conveyorAt returns the authoritative world at tick t.
func conveyorAt(t sim.Tick) world {
	if t >= 6 {
		return world{Conveyor: 3}
	}
	return world{}
}

// BeginReplay returns the world at from or ErrWorldHistoryUnavailable.
func (w *timeline) BeginReplay(from sim.Tick) (any, error) {
	if !w.available {
		return nil, fmt.Errorf("region 4: %w", sim.ErrWorldHistoryUnavailable)
	}
	w.begins++
	return conveyorAt(from), nil
}

// ViewAt returns the authoritative world view for tick t.
func (w *timeline) ViewAt(t sim.Tick) any {
	w.views = append(w.views, t)
	return conveyorAt(t)
}

// EndReplay records the end of a replay.
func (w *timeline) EndReplay() { w.ends++ }

// TestPredictionDeferred verifies deferral while world history is missing,
// retry once available with replay against the historical world, and
// escalation to hard resync after the deferral limit.
func TestPredictionDeferred(t *testing.T) {
	c := newCounter()
	tl := &timeline{}
	live := func(sim.Tick) any { return world{} }
	p, _ := New(Config[body, cmd]{Sim: c.simulation(), Ops: ops, Tolerance: 1e-9, Timeline: tl, WorldView: live, MaxDeferrals: 3}, 0, body{})
	for tk := sim.Tick(1); tk <= 10; tk++ {
		p.Predict(tk, inputs(tk), nil)
	}
	srv := authoritative(newCounter().simulation(), body{}, 1, 10, inputs, func(sim.Tick) []sim.Event { return nil }, func(tk sim.Tick) any { return conveyorAt(tk) })
	prev := p.State()
	r := p.Reconcile(7, srv[7])
	if r.Outcome != Deferred || !errors.Is(r.Err, sim.ErrWorldHistoryUnavailable) {
		t.Fatalf("result %v err %v", r.Outcome, r.Err)
	}
	if p.State() != prev || !p.HasDeferred() || c.steps[sim.PhaseReplay] != 0 {
		t.Fatal("deferral changed state or replayed")
	}
	if r, ok := p.RetryDeferred(); !ok || r.Outcome != Deferred {
		t.Fatalf("retry %v %v", r.Outcome, ok)
	}
	if r := p.Reconcile(7, srv[7]); r.Outcome != Stale {
		t.Fatalf("duplicate deferred snapshot = %v", r.Outcome)
	}
	tl.available = true
	r, ok := p.RetryDeferred()
	if !ok || r.Outcome != Corrected || r.ReplayedTicks != 3 {
		t.Fatalf("resolved retry %+v", r)
	}
	if p.State() != srv[10] {
		t.Fatalf("state %+v, want %+v", p.State(), srv[10])
	}
	if fmt.Sprint(tl.views) != "[8 9 10]" || tl.begins != 1 || tl.ends != 1 {
		t.Fatalf("timeline views %v begins %d ends %d", tl.views, tl.begins, tl.ends)
	}
	if fmt.Sprint(c.views) != "[3 3 3]" {
		t.Fatalf("replay world views %v", c.views)
	}
	if _, ok := p.RetryDeferred(); ok {
		t.Fatal("deferral not cleared")
	}

	tl2 := &timeline{}
	q, _ := New(Config[body, cmd]{Sim: c.simulation(), Ops: ops, Timeline: tl2, MaxDeferrals: 2}, 0, body{})
	for tk := sim.Tick(1); tk <= 10; tk++ {
		q.Predict(tk, inputs(tk), nil)
	}
	outcomes := []Outcome{q.Reconcile(5, body{X: 50}).Outcome}
	for i := 0; i < 2; i++ {
		r, _ := q.RetryDeferred()
		outcomes = append(outcomes, r.Outcome)
	}
	if fmt.Sprint(outcomes) != "[deferred deferred hard-resync]" {
		t.Fatalf("escalation outcomes %v", outcomes)
	}
	if q.State().X != 50 || q.HasDeferred() {
		t.Fatalf("escalated state %+v", q.State())
	}

	tl3 := &timeline{}
	w, _ := New(Config[body, cmd]{Sim: c.simulation(), Ops: ops, Timeline: tl3, MaxDeferTicks: 5}, 0, body{})
	for tk := sim.Tick(1); tk <= 10; tk++ {
		w.Predict(tk, inputs(tk), nil)
	}
	w.Reconcile(5, body{X: 50})
	for tk := sim.Tick(11); tk <= 16; tk++ {
		w.Predict(tk, inputs(tk), nil)
	}
	if r, _ := w.RetryDeferred(); r.Outcome != HardResync || r.Reason != ResyncDeferralLimit {
		t.Fatalf("tick-limit escalation %v %v", r.Outcome, r.Reason)
	}
}

// BenchmarkPredictReconcile60 measures one Predict plus a mismatching
// Reconcile that replays 60 ticks.
func BenchmarkPredictReconcile60(b *testing.B) {
	p, _ := New(Config[body, cmd]{Sim: newCounterless(), Ops: ops, HistoryCapacity: 128}, 0, body{})
	for tk := sim.Tick(1); tk <= 60; tk++ {
		p.Predict(tk, inputs(tk), nil)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tk := p.Tick() + 1
		p.Predict(tk, inputs(tk), nil)
		auth, _ := p.StateAt(tk - 60)
		auth.X += 0.5
		if r := p.Reconcile(tk-60, auth); r.ReplayedTicks != 60 {
			b.Fatalf("replayed %d", r.ReplayedTicks)
		}
	}
}

// newCounterless returns the test simulation without step recording.
func newCounterless() sim.Simulation[body, cmd] {
	return sim.SimulationFunc[body, cmd](func(ctx *sim.Context, s body, in cmd, evs []sim.Event) body {
		s.V = in.Move
		s.X += s.V * ctx.DT
		return s
	})
}
