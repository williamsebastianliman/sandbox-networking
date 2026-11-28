// Package timesync implements the client network clock: RTT, jitter and
// minimum-RTT tracking (RFC 6298 smoothing), NTP-style server tick offset
// estimation with drift correction, the prediction timeline that keeps the
// locally predicted tick a safe lead ahead of the server, and the
// interpolation timeline that renders remote state a safe, adaptive delay
// behind the server. All types are sans-IO: the caller supplies clock
// timestamps and server tick values. None of the types are safe for
// concurrent use.
package timesync

import (
	"errors"
	"math"
	"time"
)

// Estimator defaults.
const (
	// DefaultTickRate is the default server simulation rate in hertz.
	DefaultTickRate = 60
	// DefaultWindow is the default number of retained sync samples.
	DefaultWindow = 32
	// DefaultMaxRTT is the default largest accepted round-trip time.
	DefaultMaxRTT = 3 * time.Second
	// DefaultFilterFloor is the default minimum RTT filter band.
	DefaultFilterFloor = 2 * time.Millisecond
	// DefaultMaxDrift is the default largest accepted relative clock drift.
	DefaultMaxDrift = 0.01
	// DefaultDriftMinSpan is the default sample time span required to fit drift.
	DefaultDriftMinSpan = 10 * time.Second
	// DefaultResyncThreshold is the default model error that marks a sample as an outlier.
	DefaultResyncThreshold = 500 * time.Millisecond
	// DefaultResyncSamples is the default number of consecutive outliers that resets the model.
	DefaultResyncSamples = 3
)

// rttAlpha and rttBeta are the RFC 6298 smoothing gains.
const (
	rttAlpha = 1.0 / 8
	rttBeta  = 1.0 / 4
)

// Errors returned by Estimator.AddSample.
var (
	// ErrInvalidSample reports timestamps that are out of order.
	ErrInvalidSample = errors.New("timesync: invalid sample timestamps")
	// ErrRTTTooLarge reports a round-trip time above Config.MaxRTT.
	ErrRTTTooLarge = errors.New("timesync: round-trip time too large")
)

// Sample is one completed time-sync request/response exchange.
type Sample struct {
	// ClientSend is the local clock time at which the request was sent.
	ClientSend time.Time
	// ClientReceive is the local clock time at which the response arrived.
	ClientReceive time.Time
	// ServerReceive is the fractional server tick at which the request was received.
	ServerReceive float64
	// ServerSend is the fractional server tick at which the response was
	// sent; values below ServerReceive (such as 0) mean ServerReceive.
	ServerSend float64
}

// Config configures an Estimator. Zero fields select defaults.
type Config struct {
	// TickRate is the nominal server tick rate in hertz.
	TickRate float64
	// Window is the number of retained samples used for offset and drift fitting.
	Window int
	// MaxRTT rejects samples with a larger round-trip time.
	MaxRTT time.Duration
	// FilterFloor is the minimum width of the minimum-RTT acceptance band.
	FilterFloor time.Duration
	// FilterK scales RTTVar into the minimum-RTT acceptance band; default 1.
	FilterK float64
	// MaxDrift bounds the estimated relative drift of the server clock.
	MaxDrift float64
	// DriftMinSpan is the minimum time span of good samples needed to fit drift.
	DriftMinSpan time.Duration
	// ResyncThreshold is the model error, beyond the sample's own
	// uncertainty, that marks a sample as an outlier.
	ResyncThreshold time.Duration
	// ResyncSamples is the number of consecutive outliers that reset the model.
	ResyncSamples int
	// InitialSamples is the number of rapid requests suggested before
	// switching to the steady interval; default 5.
	InitialSamples int
	// InitialInterval is the suggested request interval during the initial burst; default 100 ms.
	InitialInterval time.Duration
	// Interval is the suggested steady request interval; default 1 s.
	Interval time.Duration
}

// withDefaults returns c with zero fields replaced by defaults.
func (c Config) withDefaults() Config {
	if !(c.TickRate > 0) {
		c.TickRate = DefaultTickRate
	}
	if c.Window <= 0 {
		c.Window = DefaultWindow
	}
	if c.MaxRTT <= 0 {
		c.MaxRTT = DefaultMaxRTT
	}
	if c.FilterFloor <= 0 {
		c.FilterFloor = DefaultFilterFloor
	}
	if !(c.FilterK > 0) {
		c.FilterK = 1
	}
	if !(c.MaxDrift > 0) {
		c.MaxDrift = DefaultMaxDrift
	}
	if c.DriftMinSpan <= 0 {
		c.DriftMinSpan = DefaultDriftMinSpan
	}
	if c.ResyncThreshold <= 0 {
		c.ResyncThreshold = DefaultResyncThreshold
	}
	if c.ResyncSamples <= 0 {
		c.ResyncSamples = DefaultResyncSamples
	}
	if c.InitialSamples <= 0 {
		c.InitialSamples = 5
	}
	if c.InitialInterval <= 0 {
		c.InitialInterval = 100 * time.Millisecond
	}
	if c.Interval <= 0 {
		c.Interval = time.Second
	}
	return c
}

// EstimatorStats reports the estimator state and counters.
type EstimatorStats struct {
	// Synced reports whether at least one sample has been accepted.
	Synced bool
	// Samples is the number of accepted samples.
	Samples uint64
	// Rejected is the number of invalid or oversized samples.
	Rejected uint64
	// Outliers is the number of samples that disagreed with the model.
	Outliers uint64
	// Resyncs is the number of model resets caused by persistent outliers.
	Resyncs uint64
	// RTT is the smoothed round-trip time.
	RTT time.Duration
	// RTTVar is the smoothed round-trip time mean deviation (jitter).
	RTTVar time.Duration
	// MinRTT is the smallest round-trip time in the sample window.
	MinRTT time.Duration
	// LastRTT is the most recent round-trip time.
	LastRTT time.Duration
	// OneWay is the estimated one-way latency.
	OneWay time.Duration
	// Drift is the estimated relative server clock rate error.
	Drift float64
	// TickRate is the estimated server tick rate in local ticks per second.
	TickRate float64
}

// point is one retained sample in model coordinates.
type point struct {
	x   float64
	y   float64
	rtt float64
}

// Estimator estimates the server tick as a linear function of local
// monotonic time from time-sync samples, filtering by minimum RTT and fitting
// drift once enough time span is available.
type Estimator struct {
	cfg      Config
	nominal  float64
	epoch    time.Time
	pts      []point
	head     int
	outliers []point
	a        float64
	b        float64
	synced   bool
	rttInit  bool
	srtt     float64
	rttvar   float64
	lastRTT  float64
	minRTT   float64
	stats    EstimatorStats
	requests int
	lastReq  time.Time
}

// NewEstimator returns an Estimator configured by cfg with defaults applied.
func NewEstimator(cfg Config) *Estimator {
	cfg = cfg.withDefaults()
	return &Estimator{cfg: cfg, nominal: cfg.TickRate, b: cfg.TickRate}
}

// Config returns the effective configuration.
func (e *Estimator) Config() Config { return e.cfg }

// Synced reports whether the estimator has accepted at least one sample.
func (e *Estimator) Synced() bool { return e.synced }

// AddSample validates s, updates RTT statistics and refits the clock model.
// It returns ErrInvalidSample or ErrRTTTooLarge for rejected samples.
func (e *Estimator) AddSample(s Sample) error {
	if s.ClientReceive.Before(s.ClientSend) || s.ServerReceive < 0 || math.IsNaN(s.ServerReceive) {
		e.stats.Rejected++
		return ErrInvalidSample
	}
	srvSend := s.ServerSend
	if srvSend < s.ServerReceive || math.IsNaN(srvSend) {
		srvSend = s.ServerReceive
	}
	hold := (srvSend - s.ServerReceive) / e.nominal
	total := s.ClientReceive.Sub(s.ClientSend).Seconds()
	rtt := math.Max(0, total-hold)
	if rtt > e.cfg.MaxRTT.Seconds() {
		e.stats.Rejected++
		return ErrRTTTooLarge
	}
	if !e.synced {
		e.epoch = s.ClientSend
	}
	mid := s.ClientSend.Add(time.Duration(float64(s.ClientReceive.Sub(s.ClientSend)) / 2))
	p := point{x: mid.Sub(e.epoch).Seconds(), y: (s.ServerReceive + srvSend) / 2, rtt: rtt}
	e.updateRTT(rtt)
	e.stats.Samples++
	if e.synced {
		resid := math.Abs(p.y - (e.a + e.b*p.x))
		if resid-rtt/2*e.nominal > e.cfg.ResyncThreshold.Seconds()*e.nominal {
			e.stats.Outliers++
			e.outliers = append(e.outliers, p)
			if len(e.outliers) < e.cfg.ResyncSamples {
				return nil
			}
			e.stats.Resyncs++
			e.pts = e.pts[:0]
			e.head = 0
			e.b = e.nominal
			for _, o := range e.outliers {
				e.push(o)
			}
			e.outliers = e.outliers[:0]
			e.refit()
			return nil
		}
	}
	e.outliers = e.outliers[:0]
	e.push(p)
	e.synced = true
	e.refit()
	return nil
}

// updateRTT folds rtt seconds into the RFC 6298 smoothed estimators.
func (e *Estimator) updateRTT(rtt float64) {
	if !e.rttInit {
		e.srtt = rtt
		e.rttvar = rtt / 2
		e.rttInit = true
	} else {
		e.rttvar = (1-rttBeta)*e.rttvar + rttBeta*math.Abs(e.srtt-rtt)
		e.srtt = (1-rttAlpha)*e.srtt + rttAlpha*rtt
	}
	e.lastRTT = rtt
}

// push appends p to the bounded sample ring.
func (e *Estimator) push(p point) {
	if len(e.pts) < e.cfg.Window {
		e.pts = append(e.pts, p)
		return
	}
	e.pts[e.head] = p
	e.head = (e.head + 1) % len(e.pts)
}

// refit recomputes the minimum RTT, the drift slope and the offset from the
// samples inside the minimum-RTT acceptance band.
func (e *Estimator) refit() {
	if len(e.pts) == 0 {
		return
	}
	minRTT := math.Inf(1)
	for _, p := range e.pts {
		minRTT = math.Min(minRTT, p.rtt)
	}
	e.minRTT = minRTT
	band := math.Max(e.cfg.FilterFloor.Seconds(), e.cfg.FilterK*e.rttvar)
	limit := minRTT + band
	var n, sx, sy, xmin, xmax float64
	xmin, xmax = math.Inf(1), math.Inf(-1)
	for _, p := range e.pts {
		if p.rtt > limit {
			continue
		}
		n++
		sx += p.x
		sy += p.y
		xmin = math.Min(xmin, p.x)
		xmax = math.Max(xmax, p.x)
	}
	mx, my := sx/n, sy/n
	if n >= 3 && xmax-xmin >= e.cfg.DriftMinSpan.Seconds() {
		var sxx, sxy float64
		for _, p := range e.pts {
			if p.rtt > limit {
				continue
			}
			dx := p.x - mx
			sxx += dx * dx
			sxy += dx * (p.y - my)
		}
		if sxx > 0 {
			lo, hi := e.nominal*(1-e.cfg.MaxDrift), e.nominal*(1+e.cfg.MaxDrift)
			e.b = math.Min(hi, math.Max(lo, sxy/sxx))
		}
	}
	e.a = my - e.b*mx
}

// ServerTick returns the estimated fractional server tick at local time now,
// or 0 before the first sample.
func (e *Estimator) ServerTick(now time.Time) float64 {
	if !e.synced {
		return 0
	}
	return e.a + e.b*now.Sub(e.epoch).Seconds()
}

// TickRate returns the estimated server tick rate in ticks per local second,
// which includes the estimated drift.
func (e *Estimator) TickRate() float64 { return e.b }

// NominalTickRate returns the configured server tick rate in hertz.
func (e *Estimator) NominalTickRate() float64 { return e.nominal }

// Drift returns the estimated relative server clock rate error.
func (e *Estimator) Drift() float64 { return e.b/e.nominal - 1 }

// RTT returns the smoothed round-trip time.
func (e *Estimator) RTT() time.Duration { return seconds(e.srtt) }

// RTTVar returns the smoothed round-trip time mean deviation.
func (e *Estimator) RTTVar() time.Duration { return seconds(e.rttvar) }

// MinRTT returns the smallest round-trip time in the current window.
func (e *Estimator) MinRTT() time.Duration { return seconds(e.minRTT) }

// OneWay returns the estimated one-way latency, half the smoothed RTT.
func (e *Estimator) OneWay() time.Duration { return seconds(e.srtt / 2) }

// RequestDue reports whether a new time-sync request should be sent at now:
// rapidly during the initial burst, then at the steady interval.
func (e *Estimator) RequestDue(now time.Time) bool {
	if e.requests == 0 {
		return true
	}
	iv := e.cfg.Interval
	if e.requests < e.cfg.InitialSamples {
		iv = e.cfg.InitialInterval
	}
	return now.Sub(e.lastReq) >= iv
}

// RequestSent records that a time-sync request was sent at now.
func (e *Estimator) RequestSent(now time.Time) {
	e.requests++
	e.lastReq = now
}

// Stats returns the estimator statistics.
func (e *Estimator) Stats() EstimatorStats {
	s := e.stats
	s.Synced = e.synced
	s.RTT = e.RTT()
	s.RTTVar = e.RTTVar()
	s.MinRTT = e.MinRTT()
	s.LastRTT = seconds(e.lastRTT)
	s.OneWay = e.OneWay()
	s.Drift = e.Drift()
	s.TickRate = e.b
	return s
}

// Reset discards all samples, the clock model and the RTT estimates; the
// counters are kept.
func (e *Estimator) Reset() {
	e.pts = e.pts[:0]
	e.head = 0
	e.outliers = e.outliers[:0]
	e.synced = false
	e.a, e.b = 0, e.nominal
	e.srtt, e.rttvar, e.minRTT, e.lastRTT = 0, 0, 0, 0
	e.rttInit = false
	e.requests = 0
}

// seconds converts s seconds into a Duration.
func seconds(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }
