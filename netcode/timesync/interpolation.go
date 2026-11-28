package timesync

import (
	"math"
	"time"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/netcode/stats"
)

// InterpolationConfig configures an InterpolationClock. Zero fields select defaults.
type InterpolationConfig struct {
	// SnapshotRate is the server snapshot send rate in hertz; default 20.
	SnapshotRate float64
	// MinDelay is the smallest interpolation delay; default 50 ms.
	MinDelay time.Duration
	// MaxDelay is the largest interpolation delay; default 1 s.
	MaxDelay time.Duration
	// JitterMultiplier scales the measured jitter into the safety margin; default 2.
	JitterMultiplier float64
	// TargetBuffer is the desired buffered headroom in snapshot intervals; default 1.
	TargetBuffer float64
	// TargetUnderrunProbability selects how many consecutive lost snapshots
	// the delay covers: the smallest N with loss^(N+1) below it; default 0.01.
	TargetUnderrunProbability float64
	// MaxLossCover bounds the number of covered consecutive losses; default 3.
	MaxLossCover int
	// MaxRateDelta bounds the playback rate to [1-d, 1+d]; default 0.1.
	MaxRateDelta float64
	// CorrectionTime is the time constant of the playback-rate controller; default 500 ms.
	CorrectionTime time.Duration
	// SnapThreshold is the timeline error beyond which the timeline snaps
	// forward (or holds when ahead); default 500 ms.
	SnapThreshold time.Duration
	// DelayDecreaseRate bounds how fast the target delay may shrink, in
	// ticks per second; increases apply immediately. Default 2.
	DelayDecreaseRate float64
	// AgeWindow is the number of snapshot arrivals used for age and jitter; default 64.
	AgeWindow int
	// LossWindow is the number of expected snapshots used for the loss rate; default 128.
	LossWindow int
	// UnderrunBoost is the delay added per reported underrun, in snapshot
	// intervals; default 0.5.
	UnderrunBoost float64
	// MaxUnderrunBoost bounds the accumulated underrun boost, in snapshot
	// intervals; default 3.
	MaxUnderrunBoost float64
	// BoostDecay is the underrun boost decay in snapshot intervals per second; default 0.25.
	BoostDecay float64
	// SafetyMargin is a fixed delay added on top of the adaptive terms;
	// default 20 ms. Negative values select zero.
	SafetyMargin time.Duration
}

// withDefaults returns c with zero fields replaced by defaults.
func (c InterpolationConfig) withDefaults() InterpolationConfig {
	if !(c.SnapshotRate > 0) {
		c.SnapshotRate = 20
	}
	if c.MinDelay <= 0 {
		c.MinDelay = 50 * time.Millisecond
	}
	if c.MaxDelay <= 0 {
		c.MaxDelay = time.Second
	}
	if c.MaxDelay < c.MinDelay {
		c.MaxDelay = c.MinDelay
	}
	if !(c.JitterMultiplier > 0) {
		c.JitterMultiplier = 2
	}
	if !(c.TargetBuffer > 0) {
		c.TargetBuffer = 1
	}
	if !(c.TargetUnderrunProbability > 0) || c.TargetUnderrunProbability >= 1 {
		c.TargetUnderrunProbability = 0.01
	}
	if c.MaxLossCover <= 0 {
		c.MaxLossCover = 3
	}
	if !(c.MaxRateDelta > 0) {
		c.MaxRateDelta = 0.1
	}
	if c.CorrectionTime <= 0 {
		c.CorrectionTime = 500 * time.Millisecond
	}
	if c.SnapThreshold <= 0 {
		c.SnapThreshold = 500 * time.Millisecond
	}
	if !(c.DelayDecreaseRate > 0) {
		c.DelayDecreaseRate = 2
	}
	if c.AgeWindow <= 0 {
		c.AgeWindow = 64
	}
	if c.LossWindow <= 0 {
		c.LossWindow = 128
	}
	if !(c.UnderrunBoost > 0) {
		c.UnderrunBoost = 0.5
	}
	if !(c.MaxUnderrunBoost > 0) {
		c.MaxUnderrunBoost = 3
	}
	if !(c.BoostDecay > 0) {
		c.BoostDecay = 0.25
	}
	if c.SafetyMargin == 0 {
		c.SafetyMargin = 20 * time.Millisecond
	}
	if c.SafetyMargin < 0 {
		c.SafetyMargin = 0
	}
	return c
}

// InterpolationStats reports interpolation timeline statistics.
type InterpolationStats struct {
	// Tick is the current interpolation tick.
	Tick float64
	// Delay is the current target delay in ticks.
	Delay float64
	// RawDelay is the unsmoothed target delay in ticks.
	RawDelay float64
	// Lag is the estimated server tick minus the interpolation tick.
	Lag float64
	// PlaybackRate is the last applied playback rate.
	PlaybackRate float64
	// AgeMean is the mean snapshot age at arrival in ticks.
	AgeMean float64
	// Jitter is the jitter estimate in ticks used for the margin.
	Jitter float64
	// Loss is the estimated snapshot loss rate in [0, 1].
	Loss float64
	// LossCover is the number of consecutive lost snapshots covered.
	LossCover int
	// Buffered is the newest snapshot tick minus the interpolation tick.
	Buffered float64
	// Snapshots is the number of observed snapshot arrivals.
	Snapshots uint64
	// OutOfOrder is the number of arrivals older than the newest snapshot.
	OutOfOrder uint64
	// Lost is the number of snapshots inferred lost from tick gaps.
	Lost uint64
	// Underruns is the number of reported buffer underruns.
	Underruns uint64
	// Snaps is the number of forward timeline snaps after start.
	Snaps uint64
	// HoldFrames is the number of frames held to avoid moving backward.
	HoldFrames uint64
}

// InterpolationClock drives the remote-entity render timeline at
// EstimatedServerTick - Delay. The target delay adapts to the measured
// snapshot age and jitter, RTT jitter, snapshot loss and reported underruns,
// within [MinDelay, MaxDelay]. The timeline is monotonic: it advances by
// elapsed × tickRate × playbackRate with the playback rate bounded around
// 1, snaps once at start or forward across large gaps, and holds instead of
// moving backward.
type InterpolationClock struct {
	est      *Estimator
	cfg      InterpolationConfig
	interval float64
	started  bool
	last     time.Time
	pos      float64
	delay    float64
	raw      float64
	rate     float64
	newest   sim.Tick
	hasSnap  bool
	ages     *stats.Window
	lossBits []bool
	lossHead int
	lossLost int
	boost    float64
	jitter   float64
	cover    int
	stats    InterpolationStats
}

// NewInterpolationClock returns an InterpolationClock using est for the
// server time estimate.
func NewInterpolationClock(est *Estimator, cfg InterpolationConfig) *InterpolationClock {
	cfg = cfg.withDefaults()
	return &InterpolationClock{
		est:      est,
		cfg:      cfg,
		interval: est.NominalTickRate() / cfg.SnapshotRate,
		rate:     1,
		ages:     stats.NewWindow(cfg.AgeWindow),
		lossBits: make([]bool, 0, cfg.LossWindow),
	}
}

// Config returns the effective configuration.
func (c *InterpolationClock) Config() InterpolationConfig { return c.cfg }

// OnSnapshot records the arrival of a snapshot for server tick at local
// time received, updating age, jitter and loss estimates.
func (c *InterpolationClock) OnSnapshot(tick sim.Tick, received time.Time) {
	c.stats.Snapshots++
	if c.est.Synced() {
		c.ages.Add(c.est.ServerTick(received) - float64(tick))
	}
	if !c.hasSnap {
		c.newest = tick
		c.hasSnap = true
		c.pushLoss(false)
		return
	}
	if tick <= c.newest {
		c.stats.OutOfOrder++
		return
	}
	missing := int(math.Round(float64(tick-c.newest)/c.interval)) - 1
	if missing > c.cfg.LossWindow {
		missing = c.cfg.LossWindow
	}
	for i := 0; i < missing; i++ {
		c.pushLoss(true)
	}
	if missing > 0 {
		c.stats.Lost += uint64(missing)
	}
	c.pushLoss(false)
	c.newest = tick
}

// pushLoss appends one expected-snapshot outcome to the loss window.
func (c *InterpolationClock) pushLoss(lost bool) {
	if len(c.lossBits) < c.cfg.LossWindow {
		c.lossBits = append(c.lossBits, lost)
	} else {
		if c.lossBits[c.lossHead] {
			c.lossLost--
		}
		c.lossBits[c.lossHead] = lost
		c.lossHead = (c.lossHead + 1) % len(c.lossBits)
	}
	if lost {
		c.lossLost++
	}
}

// ReportUnderrun records that rendering ran past the newest buffered
// snapshot; each report temporarily increases the delay.
func (c *InterpolationClock) ReportUnderrun() {
	c.stats.Underruns++
	c.boost = math.Min(c.cfg.MaxUnderrunBoost, c.boost+c.cfg.UnderrunBoost)
}

// Loss returns the estimated snapshot loss rate in [0, 1].
func (c *InterpolationClock) Loss() float64 {
	if len(c.lossBits) == 0 {
		return 0
	}
	return float64(c.lossLost) / float64(len(c.lossBits))
}

// lossCover returns the number of consecutive lost snapshots to cover for
// loss rate p.
func (c *InterpolationClock) lossCover(p float64) int {
	if p <= 0 {
		return 0
	}
	if p >= 1 {
		return c.cfg.MaxLossCover
	}
	n := int(math.Ceil(math.Log(c.cfg.TargetUnderrunProbability)/math.Log(p)-1e-9)) - 1
	if n < 0 {
		n = 0
	}
	if n > c.cfg.MaxLossCover {
		n = c.cfg.MaxLossCover
	}
	return n
}

// ComputeTargetDelay returns the unsmoothed target delay in ticks:
// (TargetBuffer + lossCover + boost) snapshot intervals + mean snapshot age +
// JitterMultiplier × jitter, clamped to [MinDelay, MaxDelay].
func (c *InterpolationClock) ComputeTargetDelay() float64 {
	hz := c.est.NominalTickRate()
	age := c.est.OneWay().Seconds() * hz
	ageStd := 0.0
	if c.ages.Len() > 0 {
		age = c.ages.Mean()
		ageStd = c.ages.StdDev()
	}
	c.jitter = math.Max(ageStd, c.est.RTTVar().Seconds()*hz/2)
	c.cover = c.lossCover(c.Loss())
	d := (c.cfg.TargetBuffer+float64(c.cover)+c.boost)*c.interval + age + c.cfg.JitterMultiplier*c.jitter + c.cfg.SafetyMargin.Seconds()*hz
	lo, hi := c.cfg.MinDelay.Seconds()*hz, c.cfg.MaxDelay.Seconds()*hz
	return math.Min(hi, math.Max(lo, d))
}

// Advance moves the interpolation timeline to local time now and returns the
// fractional interpolation tick. Before the estimator is synced it returns 0.
func (c *InterpolationClock) Advance(now time.Time) float64 {
	if !c.est.Synced() {
		return c.pos
	}
	elapsed := 0.0
	if c.started {
		elapsed = math.Max(0, now.Sub(c.last).Seconds())
	}
	c.last = now
	c.boost = math.Max(0, c.boost-c.cfg.BoostDecay*elapsed)
	c.raw = c.ComputeTargetDelay()
	if !c.started || c.raw > c.delay {
		c.delay = c.raw
	} else {
		c.delay = math.Max(c.raw, c.delay-c.cfg.DelayDecreaseRate*elapsed)
	}
	hz := c.est.NominalTickRate()
	desired := c.est.ServerTick(now) - c.delay
	if !c.started {
		c.pos = math.Max(0, desired)
		c.started = true
		c.rate = 1
		return c.pos
	}
	step := elapsed * c.est.TickRate()
	err := desired - (c.pos + step)
	snap := c.cfg.SnapThreshold.Seconds() * hz
	switch {
	case err > snap:
		c.pos = desired
		c.rate = 1
		c.stats.Snaps++
	case err < -snap:
		c.rate = 0
		c.stats.HoldFrames++
	default:
		d := err / (c.cfg.CorrectionTime.Seconds() * hz)
		c.rate = 1 + math.Min(c.cfg.MaxRateDelta, math.Max(-c.cfg.MaxRateDelta, d))
		c.pos += step * c.rate
	}
	return c.pos
}

// Tick returns the current fractional interpolation tick.
func (c *InterpolationClock) Tick() float64 { return c.pos }

// Delay returns the current target delay in ticks.
func (c *InterpolationClock) Delay() float64 { return c.delay }

// DelayDuration returns the current target delay as a duration.
func (c *InterpolationClock) DelayDuration() time.Duration {
	return seconds(c.delay / c.est.NominalTickRate())
}

// PlaybackRate returns the last applied playback rate.
func (c *InterpolationClock) PlaybackRate() float64 { return c.rate }

// Started reports whether the timeline has been initialized.
func (c *InterpolationClock) Started() bool { return c.started }

// Reset forgets the timeline so the next Advance snaps to the target again;
// measurement windows are kept.
func (c *InterpolationClock) Reset() {
	c.started = false
	c.rate = 1
}

// Stats returns interpolation timeline statistics; Lag uses the time of the
// last Advance.
func (c *InterpolationClock) Stats() InterpolationStats {
	s := c.stats
	s.Tick = c.pos
	s.Delay = c.delay
	s.RawDelay = c.raw
	s.PlaybackRate = c.rate
	s.AgeMean = c.ages.Mean()
	s.Jitter = c.jitter
	s.Loss = c.Loss()
	s.LossCover = c.cover
	if c.started {
		s.Lag = c.est.ServerTick(c.last) - c.pos
	}
	if c.hasSnap {
		s.Buffered = float64(c.newest) - c.pos
	}
	return s
}
