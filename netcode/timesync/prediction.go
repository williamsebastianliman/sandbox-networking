package timesync

import (
	"math"
	"time"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/netcode/stats"
)

// leadEpsilon is the fraction of a tick ignored when rounding the lead up,
// so vanishing jitter does not add a whole tick.
const leadEpsilon = 0.05

// PredictionConfig configures a PredictionClock. Zero fields select defaults.
type PredictionConfig struct {
	// InputSendInterval is the interval between input packets; default 1/30 s.
	InputSendInterval time.Duration
	// CommandSlack is the desired safety margin for inputs arriving at the
	// server; default one tick.
	CommandSlack time.Duration
	// JitterMultiplier scales RTTVar into the jitter margin; default 2.
	JitterMultiplier float64
	// MinLead is the smallest prediction lead in ticks; default 1.
	MinLead float64
	// MaxLead is the largest prediction lead in ticks; default 60.
	MaxLead float64
	// LeadChangeRate bounds how fast the lead moves toward its target, in
	// ticks per second; default 4.
	LeadChangeRate float64
	// MaxTimeScaleDelta bounds the normal time scale to [1-d, 1+d]; default 0.05.
	MaxTimeScaleDelta float64
	// CorrectionTime is the time constant of the proportional time-scale
	// controller; default 1 s.
	CorrectionTime time.Duration
	// CatchUpThreshold is the error in ticks above which the catch-up scale
	// is used; default 12.
	CatchUpThreshold float64
	// CatchUpScale is the time scale used while far behind; default 2.
	CatchUpScale float64
	// HoldThreshold is the error in ticks below whose negative the timeline
	// holds (scale 0); default 12.
	HoldThreshold float64
	// MaxTicksPerFrame bounds the ticks returned by one Advance; default 8.
	MaxTicksPerFrame int
	// TargetSlack is the desired minimum server-reported command slack in
	// ticks; default 2.
	TargetSlack float64
	// SlackDeadband is the tolerated deviation from TargetSlack in ticks; default 1.5.
	SlackDeadband float64
	// SlackGain is the lead adjustment per tick of slack error per report; default 0.05.
	SlackGain float64
	// MaxSlackAdjust bounds the feedback lead adjustment in ticks; default 8.
	// The adjustment only adds lead above the latency-based target, so delayed
	// feedback can never reduce the lead below the measured network delay.
	MaxSlackAdjust float64
	// SlackWindow is the number of slack reports whose minimum is used; default 8.
	SlackWindow int
}

// withDefaults returns c with zero fields replaced by defaults for tick rate hz.
func (c PredictionConfig) withDefaults(hz float64) PredictionConfig {
	if c.InputSendInterval <= 0 {
		c.InputSendInterval = time.Second / 30
	}
	if c.CommandSlack <= 0 {
		c.CommandSlack = seconds(1 / hz)
	}
	if !(c.JitterMultiplier > 0) {
		c.JitterMultiplier = 2
	}
	if !(c.MinLead > 0) {
		c.MinLead = 1
	}
	if !(c.MaxLead > 0) {
		c.MaxLead = 60
	}
	if c.MaxLead < c.MinLead {
		c.MaxLead = c.MinLead
	}
	if !(c.LeadChangeRate > 0) {
		c.LeadChangeRate = 4
	}
	if !(c.MaxTimeScaleDelta > 0) {
		c.MaxTimeScaleDelta = 0.05
	}
	if c.CorrectionTime <= 0 {
		c.CorrectionTime = time.Second
	}
	if !(c.CatchUpThreshold > 0) {
		c.CatchUpThreshold = 12
	}
	if !(c.CatchUpScale > 1) {
		c.CatchUpScale = 2
	}
	if !(c.HoldThreshold > 0) {
		c.HoldThreshold = 12
	}
	if c.MaxTicksPerFrame <= 0 {
		c.MaxTicksPerFrame = 8
	}
	if !(c.TargetSlack > 0) {
		c.TargetSlack = 2
	}
	if !(c.SlackDeadband > 0) {
		c.SlackDeadband = 1.5
	}
	if !(c.SlackGain > 0) {
		c.SlackGain = 0.05
	}
	if !(c.MaxSlackAdjust > 0) {
		c.MaxSlackAdjust = 8
	}
	if c.SlackWindow <= 0 {
		c.SlackWindow = 8
	}
	return c
}

// Frame is the result of one PredictionClock.Advance call.
type Frame struct {
	// Ticks is the number of ticks to predict this frame.
	Ticks int
	// First is the first tick to predict; valid when Ticks > 0.
	First sim.Tick
	// Tick is the last predicted tick after this frame.
	Tick sim.Tick
	// Position is the fractional prediction timeline position.
	Position float64
	// Alpha is the fraction of the next tick elapsed, for rendering.
	Alpha float64
	// TimeScale is the applied simulation speed factor.
	TimeScale float64
	// Lead is the current rate-limited lead in ticks.
	Lead float64
	// TargetLead is the lead the timeline converges to, in ticks.
	TargetLead float64
	// Error is the target position minus the position reached at normal
	// speed, in ticks; it drives the time scale.
	Error float64
	// Started reports that this frame initialized the timeline.
	Started bool
}

// PredictionStats reports prediction timeline statistics.
type PredictionStats struct {
	// Frames is the number of Advance calls after synchronization.
	Frames uint64
	// Ticks is the total number of ticks returned.
	Ticks uint64
	// CatchUpFrames counts frames that used the catch-up scale.
	CatchUpFrames uint64
	// HoldFrames counts frames that held the timeline.
	HoldFrames uint64
	// TruncatedFrames counts frames limited by MaxTicksPerFrame.
	TruncatedFrames uint64
	// Lead is the current lead in ticks.
	Lead float64
	// TargetLead is the current target lead in ticks.
	TargetLead float64
	// SlackAdjust is the current feedback lead adjustment in ticks.
	SlackAdjust float64
	// LastSlack is the last server-reported command slack in ticks.
	LastSlack float64
	// TimeScale is the last applied time scale.
	TimeScale float64
}

// PredictionClock drives the client prediction timeline at
// EstimatedServerTick + Lead. The lead target is
// ceil((oneWay + jitterMargin + inputSendInterval + commandSlack)/dt) plus a
// server-feedback adjustment, clamped to [MinLead, MaxLead] and approached at
// a bounded rate. Ticks are never skipped or repeated: the timeline speeds up
// or slows down slightly, catches up faster when far behind, or holds when
// far ahead.
type PredictionClock struct {
	est       *Estimator
	cfg       PredictionConfig
	started   bool
	last      time.Time
	pos       float64
	lastTick  sim.Tick
	lead      float64
	target    float64
	scale     float64
	slackAdj  float64
	slackWin  *stats.Window
	lastSlack float64
	stats     PredictionStats
}

// NewPredictionClock returns a PredictionClock using est for the server time estimate.
func NewPredictionClock(est *Estimator, cfg PredictionConfig) *PredictionClock {
	cfg = cfg.withDefaults(est.NominalTickRate())
	return &PredictionClock{est: est, cfg: cfg, scale: 1, slackWin: stats.NewWindow(cfg.SlackWindow)}
}

// Config returns the effective configuration.
func (p *PredictionClock) Config() PredictionConfig { return p.cfg }

// ComputeTargetLead returns the current lead target in ticks from the
// estimator's latency and jitter and the slack feedback adjustment.
func (p *PredictionClock) ComputeTargetLead() float64 {
	hz := p.est.NominalTickRate()
	sum := p.est.OneWay().Seconds() +
		p.cfg.JitterMultiplier*p.est.RTTVar().Seconds() +
		p.cfg.InputSendInterval.Seconds() +
		p.cfg.CommandSlack.Seconds()
	lead := math.Ceil(sum*hz-leadEpsilon) + p.slackAdj
	return math.Min(p.cfg.MaxLead, math.Max(p.cfg.MinLead, lead))
}

// ReportCommandSlack feeds a server-measured command slack: how many ticks
// before its execution the newest input arrived (negative means late). The
// minimum of recent reports is kept inside TargetSlack ± SlackDeadband by
// adjusting the lead.
func (p *PredictionClock) ReportCommandSlack(ticks float64) {
	p.lastSlack = ticks
	p.slackWin.Add(ticks)
	m := p.slackWin.Min()
	lo := p.cfg.TargetSlack - p.cfg.SlackDeadband
	hi := p.cfg.TargetSlack + p.cfg.SlackDeadband
	switch {
	case m < lo:
		gain := p.cfg.SlackGain
		if ticks < 0 {
			gain *= 2
		}
		p.slackAdj += gain * (lo - m)
	case m > hi:
		p.slackAdj -= p.cfg.SlackGain * (m - hi)
	}
	p.slackAdj = math.Min(p.cfg.MaxSlackAdjust, math.Max(0, p.slackAdj))
}

// Advance moves the prediction timeline to local time now and returns the
// ticks to predict this frame. Before the estimator is synced it returns an
// empty Frame. The first synced call starts the timeline at the target
// position and returns exactly one tick.
func (p *PredictionClock) Advance(now time.Time) Frame {
	if !p.est.Synced() {
		return Frame{}
	}
	elapsed := 0.0
	if p.started {
		elapsed = math.Max(0, now.Sub(p.last).Seconds())
	}
	p.last = now
	p.target = p.ComputeTargetLead()
	f := Frame{TargetLead: p.target}
	if !p.started {
		p.lead = p.target
		p.pos = math.Max(1, p.est.ServerTick(now)+p.lead)
		p.lastTick = sim.Tick(math.Floor(p.pos)) - 1
		p.started = true
		p.scale = 1
		f.Started = true
	} else {
		p.lead = moveToward(p.lead, p.target, p.cfg.LeadChangeRate*elapsed)
		step := elapsed * p.est.TickRate()
		f.Error = p.est.ServerTick(now) + p.lead - (p.pos + step)
		p.scale = p.timeScale(f.Error)
		p.pos += step * p.scale
	}
	p.stats.Frames++
	n := int64(math.Floor(p.pos)) - int64(p.lastTick)
	if n < 0 {
		n = 0
	}
	if n > int64(p.cfg.MaxTicksPerFrame) {
		n = int64(p.cfg.MaxTicksPerFrame)
		p.pos = math.Min(p.pos, float64(int64(p.lastTick)+n+1)-1e-9)
		p.stats.TruncatedFrames++
	}
	f.First = p.lastTick + 1
	p.lastTick += sim.Tick(n)
	p.stats.Ticks += uint64(n)
	f.Ticks = int(n)
	f.Tick = p.lastTick
	f.Position = p.pos
	f.Alpha = p.pos - math.Floor(p.pos)
	f.TimeScale = p.scale
	f.Lead = p.lead
	return f
}

// timeScale returns the speed factor for a position error of err ticks and
// updates the catch-up and hold counters.
func (p *PredictionClock) timeScale(err float64) float64 {
	switch {
	case err > p.cfg.CatchUpThreshold:
		p.stats.CatchUpFrames++
		return p.cfg.CatchUpScale
	case err < -p.cfg.HoldThreshold:
		p.stats.HoldFrames++
		return 0
	}
	hz := p.est.NominalTickRate()
	d := err / (p.cfg.CorrectionTime.Seconds() * hz)
	d = math.Min(p.cfg.MaxTimeScaleDelta, math.Max(-p.cfg.MaxTimeScaleDelta, d))
	return 1 + d
}

// Started reports whether the timeline has been initialized.
func (p *PredictionClock) Started() bool { return p.started }

// Tick returns the last predicted tick.
func (p *PredictionClock) Tick() sim.Tick { return p.lastTick }

// Position returns the fractional timeline position.
func (p *PredictionClock) Position() float64 { return p.pos }

// Lead returns the current lead in ticks.
func (p *PredictionClock) Lead() float64 { return p.lead }

// TargetLead returns the target lead computed by the latest Advance.
func (p *PredictionClock) TargetLead() float64 { return p.target }

// TimeScale returns the last applied speed factor.
func (p *PredictionClock) TimeScale() float64 { return p.scale }

// Reset forgets the timeline so the next Advance starts it again; the slack
// adjustment is kept.
func (p *PredictionClock) Reset() {
	p.started = false
	p.pos = 0
	p.lastTick = 0
	p.scale = 1
}

// Stats returns prediction timeline statistics.
func (p *PredictionClock) Stats() PredictionStats {
	s := p.stats
	s.Lead = p.lead
	s.TargetLead = p.target
	s.SlackAdjust = p.slackAdj
	s.LastSlack = p.lastSlack
	s.TimeScale = p.scale
	return s
}

// moveToward returns v moved toward target by at most step.
func moveToward(v, target, step float64) float64 {
	if v < target {
		return math.Min(target, v+step)
	}
	return math.Max(target, v-step)
}
