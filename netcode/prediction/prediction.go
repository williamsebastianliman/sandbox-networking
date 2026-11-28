// Package prediction implements client-side prediction with automatic
// reconciliation. A Predictor steps the shared simulation locally for every
// predicted tick, keeps bounded ring histories of inputs, events and
// independent state clones, and reconciles authoritative snapshots by
// comparing them with the prediction for the same tick, rolling back and
// replaying the stored inputs (PhaseReplay, effects suppressed) against the
// historical world when they disagree. It is sans-IO and not safe for
// concurrent use.
package prediction

import (
	"errors"
	"fmt"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
)

// Outcome is the result kind of a reconciliation.
type Outcome uint8

// Reconciliation outcomes.
const (
	// Match means the prediction agreed with the authoritative state within tolerance.
	Match Outcome = iota + 1
	// Corrected means the state was rolled back and the inputs replayed.
	Corrected
	// HardResync means the authoritative state was adopted without replay.
	HardResync
	// Stale means the snapshot was not newer than the last reconciled one and was ignored.
	Stale
	// Deferred means the historical world was unavailable; the snapshot is
	// kept for RetryDeferred.
	Deferred
	// FastForward means the snapshot was ahead of the prediction and was adopted.
	FastForward
)

// String returns the outcome name.
func (o Outcome) String() string {
	switch o {
	case Match:
		return "match"
	case Corrected:
		return "corrected"
	case HardResync:
		return "hard-resync"
	case Stale:
		return "stale"
	case Deferred:
		return "deferred"
	case FastForward:
		return "fast-forward"
	}
	return fmt.Sprintf("Outcome(%d)", uint8(o))
}

// ResyncReason explains a HardResync outcome.
type ResyncReason uint8

// Hard resync reasons.
const (
	// ResyncNone means no hard resync happened.
	ResyncNone ResyncReason = iota
	// ResyncHistoryMissing means the predicted state for the snapshot tick
	// is no longer in history.
	ResyncHistoryMissing
	// ResyncMaxRollback means the replay would exceed MaxRollbackTicks.
	ResyncMaxRollback
	// ResyncDeferralLimit means the world history stayed unavailable too long.
	ResyncDeferralLimit
)

// String returns the reason name.
func (r ResyncReason) String() string {
	switch r {
	case ResyncNone:
		return "none"
	case ResyncHistoryMissing:
		return "history-missing"
	case ResyncMaxRollback:
		return "max-rollback"
	case ResyncDeferralLimit:
		return "deferral-limit"
	}
	return fmt.Sprintf("ResyncReason(%d)", uint8(r))
}

// ErrTickOrder reports a Predict call whose tick is not the next tick.
var ErrTickOrder = errors.New("prediction: tick is not the next predicted tick")

// ErrConfig reports a configuration without a simulation.
var ErrConfig = errors.New("prediction: Sim is required")

// Config configures a Predictor. Zero fields select defaults.
type Config[S any, I any] struct {
	// Sim is the shared deterministic simulation; required.
	Sim sim.Simulation[S, I]
	// Ops copies and compares states.
	Ops sim.StateOps[S]
	// DT is the fixed step length in seconds; default 1/60.
	DT float64
	// HistoryCapacity is the number of predicted ticks retained; default 256.
	HistoryCapacity int
	// Tolerance is the largest StateOps.Diff treated as a match.
	Tolerance float64
	// MaxRollbackTicks bounds the replay length; longer replays hard-resync.
	// Default and maximum HistoryCapacity.
	MaxRollbackTicks int
	// Timeline provides the historical world during replay; nil replays
	// with WorldView.
	Timeline sim.WorldTimeline
	// WorldView returns the live world view for a predicted tick; nil means
	// no world view.
	WorldView func(t sim.Tick) any
	// MaxDeferrals is the number of consecutive deferrals after which the
	// next one escalates to a hard resync; default 4.
	MaxDeferrals int
	// MaxDeferTicks is the number of predicted ticks a deferral may stay
	// pending before escalating to a hard resync; default 30.
	MaxDeferTicks int
	// Entity is copied into every step context.
	Entity sim.EntityID
	// Player is copied into every step context.
	Player sim.PlayerID
	// World is copied into every step context.
	World sim.WorldID
	// OnEffect, when set, receives every effect emitted during prediction.
	OnEffect func(sim.Effect)
}

// Result describes one reconciliation.
type Result[S any] struct {
	// Outcome is the reconciliation kind.
	Outcome Outcome
	// Reason explains a HardResync.
	Reason ResyncReason
	// AuthTick is the authoritative snapshot tick.
	AuthTick sim.Tick
	// Tick is the current predicted tick after reconciliation.
	Tick sim.Tick
	// Error is the difference between the predicted and authoritative state
	// at AuthTick, when they were compared.
	Error float64
	// ReplayedTicks is the number of re-simulated ticks.
	ReplayedTicks int
	// Previous is the current state before reconciliation.
	Previous S
	// Current is the current state after reconciliation.
	Current S
	// Err is the world timeline error that caused a deferral.
	Err error
}

// Stats reports predictor counters.
type Stats struct {
	// Predictions is the number of predicted ticks.
	Predictions uint64
	// Reconciliations is the number of Reconcile and RetryDeferred calls.
	Reconciliations uint64
	// Matches is the number of Match outcomes.
	Matches uint64
	// Corrections is the number of Corrected outcomes.
	Corrections uint64
	// ReplayedTicks is the total number of re-simulated ticks.
	ReplayedTicks uint64
	// MaxReplay is the longest replay.
	MaxReplay int
	// LastError is the latest compared prediction error.
	LastError float64
	// MaxError is the largest compared prediction error.
	MaxError float64
	// HardResyncs is the number of HardResync outcomes.
	HardResyncs uint64
	// Deferrals is the number of Deferred outcomes.
	Deferrals uint64
	// Stale is the number of Stale outcomes.
	Stale uint64
	// FastForwards is the number of FastForward outcomes.
	FastForwards uint64
	// Effects is the number of effects emitted during prediction.
	Effects uint64
}

// record is one predicted tick in history.
type record[S any, I any] struct {
	tick   sim.Tick
	state  S
	input  I
	events []sim.Event
	ok     bool
}

// pendingSnap is a deferred authoritative snapshot.
type pendingSnap[S any] struct {
	tick  sim.Tick
	state S
}

// Predictor runs client-side prediction and reconciliation for one entity.
type Predictor[S any, I any] struct {
	cfg        Config[S, I]
	hist       []record[S, I]
	base       sim.Tick
	current    sim.Tick
	state      S
	lastAuth   sim.Tick
	deferred   *pendingSnap[S]
	deferCount int
	deferSince sim.Tick
	fx         []sim.Effect
	ctx        sim.Context
	stats      Stats
}

// New returns a Predictor whose current state is initial at tick start.
func New[S any, I any](cfg Config[S, I], start sim.Tick, initial S) (*Predictor[S, I], error) {
	if cfg.Sim == nil {
		return nil, ErrConfig
	}
	if !(cfg.DT > 0) {
		cfg.DT = 1.0 / 60
	}
	if cfg.HistoryCapacity <= 0 {
		cfg.HistoryCapacity = 256
	}
	if cfg.MaxRollbackTicks <= 0 || cfg.MaxRollbackTicks > cfg.HistoryCapacity {
		cfg.MaxRollbackTicks = cfg.HistoryCapacity
	}
	if cfg.MaxDeferrals <= 0 {
		cfg.MaxDeferrals = 4
	}
	if cfg.MaxDeferTicks <= 0 {
		cfg.MaxDeferTicks = 30
	}
	p := &Predictor[S, I]{cfg: cfg, hist: make([]record[S, I], cfg.HistoryCapacity)}
	p.Reset(start, initial)
	return p, nil
}

// Reset discards all history and pending deferrals and makes state the
// current state at tick.
func (p *Predictor[S, I]) Reset(tick sim.Tick, state S) {
	for i := range p.hist {
		p.hist[i] = record[S, I]{}
	}
	p.base = tick
	p.current = tick
	p.lastAuth = tick
	p.state = p.cfg.Ops.CloneOf(state)
	p.deferred = nil
	p.deferCount = 0
}

// slot returns the history record slot for tick.
func (p *Predictor[S, I]) slot(t sim.Tick) *record[S, I] {
	return &p.hist[uint64(t)%uint64(len(p.hist))]
}

// oldest returns the oldest tick whose record is retained.
func (p *Predictor[S, I]) oldest() sim.Tick {
	o := p.base + 1
	if span := sim.Tick(len(p.hist)); p.current >= span && p.current-span+1 > o {
		o = p.current - span + 1
	}
	return o
}

// view returns the live world view for tick t.
func (p *Predictor[S, I]) view(t sim.Tick) any {
	if p.cfg.WorldView == nil {
		return nil
	}
	return p.cfg.WorldView(t)
}

// Predict simulates tick, which must be Tick()+1, with input and events in
// PhasePredict, records an independent clone of the resulting state, and
// returns the new state and the effects emitted. The effects slice is
// reused by the next Predict call. It returns ErrTickOrder for any other tick.
func (p *Predictor[S, I]) Predict(tick sim.Tick, in I, events []sim.Event) (S, []sim.Effect, error) {
	if tick != p.current+1 {
		return p.state, nil, ErrTickOrder
	}
	p.fx = p.fx[:0]
	p.ctx = sim.Context{
		Tick: tick, DT: p.cfg.DT, Phase: sim.PhasePredict,
		Entity: p.cfg.Entity, Player: p.cfg.Player, World: p.cfg.World,
		WorldView: p.view(tick),
	}
	p.ctx.SetEffectSink(&p.fx)
	next := p.cfg.Sim.Step(&p.ctx, p.state, in, events)
	p.ctx.SetEffectSink(nil)
	var evs []sim.Event
	if len(events) > 0 {
		evs = append(make([]sim.Event, 0, len(events)), events...)
	}
	*p.slot(tick) = record[S, I]{tick: tick, state: p.cfg.Ops.CloneOf(next), input: in, events: evs, ok: true}
	p.state = next
	p.current = tick
	p.stats.Predictions++
	p.stats.Effects += uint64(len(p.fx))
	if p.cfg.OnEffect != nil {
		for _, e := range p.fx {
			p.cfg.OnEffect(e)
		}
	}
	return next, p.fx, nil
}

// Reconcile compares the authoritative state at authTick with the
// prediction for the same tick and returns the result. Snapshots not newer
// than the last reconciled one are Stale; snapshots ahead of the prediction
// are adopted (FastForward); snapshots older than the retained history or
// beyond MaxRollbackTicks cause a HardResync; matches prune history;
// mismatches roll back to the authoritative state and replay every stored
// input after authTick against the world timeline, or are Deferred when the
// timeline reports missing history.
func (p *Predictor[S, I]) Reconcile(authTick sim.Tick, auth S) Result[S] {
	p.stats.Reconciliations++
	if authTick <= p.lastAuth || (p.deferred != nil && authTick <= p.deferred.tick) {
		p.stats.Stale++
		return Result[S]{Outcome: Stale, AuthTick: authTick, Tick: p.current, Previous: p.state, Current: p.state}
	}
	return p.reconcile(authTick, auth)
}

// RetryDeferred retries a deferred snapshot. It returns false when nothing
// is deferred; otherwise it returns the new result, which escalates to a
// HardResync once the deferral limits are exceeded.
func (p *Predictor[S, I]) RetryDeferred() (Result[S], bool) {
	if p.deferred == nil {
		return Result[S]{}, false
	}
	p.stats.Reconciliations++
	d := p.deferred
	return p.reconcile(d.tick, d.state), true
}

// reconcile implements Reconcile without the staleness check.
func (p *Predictor[S, I]) reconcile(authTick sim.Tick, auth S) Result[S] {
	prev := p.state
	res := Result[S]{AuthTick: authTick, Previous: prev}
	if authTick > p.current {
		p.Reset(authTick, auth)
		p.stats.FastForwards++
		res.Outcome = FastForward
		return p.finish(res)
	}
	if authTick < p.oldest() {
		return p.hardResync(res, auth, ResyncHistoryMissing)
	}
	if int(p.current-authTick) > p.cfg.MaxRollbackTicks {
		return p.hardResync(res, auth, ResyncMaxRollback)
	}
	rec := p.slot(authTick)
	if !rec.ok || rec.tick != authTick {
		return p.hardResync(res, auth, ResyncHistoryMissing)
	}
	diff := p.cfg.Ops.Diff(rec.state, auth)
	res.Error = diff
	p.stats.LastError = diff
	if diff > p.stats.MaxError {
		p.stats.MaxError = diff
	}
	if diff <= p.cfg.Tolerance {
		p.accept(authTick)
		p.stats.Matches++
		res.Outcome = Match
		return p.finish(res)
	}
	if p.cfg.Timeline != nil {
		if _, err := p.cfg.Timeline.BeginReplay(authTick); err != nil {
			return p.deferSnap(res, authTick, auth, err)
		}
		defer p.cfg.Timeline.EndReplay()
	}
	s := p.cfg.Ops.CloneOf(auth)
	n := 0
	for t := authTick + 1; t <= p.current; t++ {
		r := p.slot(t)
		var v any
		if p.cfg.Timeline != nil {
			v = p.cfg.Timeline.ViewAt(t)
		} else {
			v = p.view(t)
		}
		p.ctx = sim.Context{
			Tick: t, DT: p.cfg.DT, Phase: sim.PhaseReplay,
			Entity: p.cfg.Entity, Player: p.cfg.Player, World: p.cfg.World,
			WorldView: v,
		}
		s = p.cfg.Sim.Step(&p.ctx, s, r.input, r.events)
		r.state = p.cfg.Ops.CloneOf(s)
		n++
	}
	p.state = s
	p.accept(authTick)
	p.stats.Corrections++
	p.stats.ReplayedTicks += uint64(n)
	if n > p.stats.MaxReplay {
		p.stats.MaxReplay = n
	}
	res.Outcome = Corrected
	res.ReplayedTicks = n
	return p.finish(res)
}

// accept marks authTick reconciled, prunes history up to it and clears deferrals.
func (p *Predictor[S, I]) accept(authTick sim.Tick) {
	for t := p.oldest(); t <= authTick && t <= p.current; t++ {
		r := p.slot(t)
		if r.tick == t {
			*r = record[S, I]{}
		}
	}
	p.base = authTick
	p.lastAuth = authTick
	p.deferred = nil
	p.deferCount = 0
}

// deferSnap records a deferral of the snapshot at authTick and escalates
// to a hard resync when the deferral limits are exceeded.
func (p *Predictor[S, I]) deferSnap(res Result[S], authTick sim.Tick, auth S, err error) Result[S] {
	if p.deferred == nil {
		p.deferSince = p.current
		p.deferCount = 0
	}
	p.deferCount++
	if p.deferCount > p.cfg.MaxDeferrals || int(p.current-p.deferSince) > p.cfg.MaxDeferTicks {
		res.Err = err
		return p.hardResync(res, auth, ResyncDeferralLimit)
	}
	if p.deferred == nil || p.deferred.tick != authTick {
		p.deferred = &pendingSnap[S]{tick: authTick, state: p.cfg.Ops.CloneOf(auth)}
	}
	p.stats.Deferrals++
	res.Outcome = Deferred
	res.Err = err
	return p.finish(res)
}

// hardResync adopts auth as the current state at the current tick, discards
// history and marks every tick up to the current one reconciled.
func (p *Predictor[S, I]) hardResync(res Result[S], auth S, reason ResyncReason) Result[S] {
	p.Reset(p.current, auth)
	p.stats.HardResyncs++
	res.Outcome = HardResync
	res.Reason = reason
	return p.finish(res)
}

// finish fills the post-reconciliation fields of res.
func (p *Predictor[S, I]) finish(res Result[S]) Result[S] {
	res.Tick = p.current
	res.Current = p.state
	return res
}

// State returns the current predicted state.
func (p *Predictor[S, I]) State() S { return p.state }

// Tick returns the current predicted tick.
func (p *Predictor[S, I]) Tick() sim.Tick { return p.current }

// LastReconciled returns the last reconciled authoritative tick.
func (p *Predictor[S, I]) LastReconciled() sim.Tick { return p.lastAuth }

// HasDeferred reports whether a snapshot is waiting for RetryDeferred.
func (p *Predictor[S, I]) HasDeferred() bool { return p.deferred != nil }

// HistoryLen returns the number of retained predicted ticks.
func (p *Predictor[S, I]) HistoryLen() int {
	if p.current < p.oldest() {
		return 0
	}
	return int(p.current - p.oldest() + 1)
}

// StateAt returns a clone of the predicted state recorded for tick t and
// whether it is retained.
func (p *Predictor[S, I]) StateAt(t sim.Tick) (S, bool) {
	r := p.slot(t)
	if t < p.oldest() || t > p.current || !r.ok || r.tick != t {
		var zero S
		return zero, false
	}
	return p.cfg.Ops.CloneOf(r.state), true
}

// InputAt returns the input recorded for tick t and whether it is retained.
func (p *Predictor[S, I]) InputAt(t sim.Tick) (I, bool) {
	r := p.slot(t)
	if t < p.oldest() || t > p.current || !r.ok || r.tick != t {
		var zero I
		return zero, false
	}
	return r.input, true
}

// Stats returns the predictor counters.
func (p *Predictor[S, I]) Stats() Stats { return p.stats }
