package tick

import (
	"time"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
)

// Default scheduler settings.
const (
	// DefaultRate is the default simulation frequency in hertz.
	DefaultRate = 60
	// DefaultMaxSteps is the default bound on steps produced by one Advance.
	DefaultMaxSteps = 8
)

// Config configures a Scheduler.
type Config struct {
	// Rate is the step frequency in hertz; 0 selects DefaultRate.
	Rate float64
	// MaxStepsPerUpdate bounds the steps produced by one Advance; excess
	// time is dropped and counted as overrun. 0 selects DefaultMaxSteps.
	MaxStepsPerUpdate int
	// SlowFrame is the frame duration above which a frame counts as slow;
	// 0 selects four step periods.
	SlowFrame time.Duration
	// StartTick is the tick completed before the first step; the first
	// step produces StartTick+1.
	StartTick sim.Tick
}

// Stats reports scheduler counters.
type Stats struct {
	// Updates is the number of Advance calls.
	Updates uint64
	// Steps is the number of steps produced by Advance.
	Steps uint64
	// ManualSteps is the number of steps produced by Step.
	ManualSteps uint64
	// MaxStepsInUpdate is the largest step count returned by one Advance.
	MaxStepsInUpdate int
	// Overruns is the number of updates whose catch-up was truncated.
	Overruns uint64
	// DroppedTicks is the total number of due steps discarded by truncation.
	DroppedTicks uint64
	// DroppedTime is the total elapsed time discarded by truncation.
	DroppedTime time.Duration
	// SlowFrames is the number of frames longer than the slow-frame threshold.
	SlowFrames uint64
	// LastFrame is the elapsed time passed to the latest Advance.
	LastFrame time.Duration
	// MaxFrame is the largest elapsed time passed to Advance.
	MaxFrame time.Duration
}

// Scheduler is a drift-free fixed-timestep accumulator. Due steps are derived
// from the exact accumulated time and the rational rate, never by summing
// rounded step durations. It is not safe for concurrent use.
type Scheduler struct {
	rate     Rate
	maxSteps int
	slow     time.Duration
	start    sim.Tick
	t        time.Duration
	done     uint64
	stats    Stats
}

// New returns a Scheduler configured by cfg with defaults applied.
func New(cfg Config) *Scheduler {
	r := NewRate(cfg.Rate)
	if r.IsZero() {
		r = NewRate(DefaultRate)
	}
	if cfg.MaxStepsPerUpdate <= 0 {
		cfg.MaxStepsPerUpdate = DefaultMaxSteps
	}
	if cfg.SlowFrame <= 0 {
		cfg.SlowFrame = 4 * r.Period()
	}
	return &Scheduler{rate: r, maxSteps: cfg.MaxStepsPerUpdate, slow: cfg.SlowFrame, start: cfg.StartTick}
}

// Rate returns the step rate.
func (s *Scheduler) Rate() Rate { return s.rate }

// DT returns the nominal step period.
func (s *Scheduler) DT() time.Duration { return s.rate.Period() }

// DTSeconds returns the step period in seconds.
func (s *Scheduler) DTSeconds() float64 { return s.rate.Seconds() }

// Tick returns the last completed tick.
func (s *Scheduler) Tick() sim.Tick { return s.start + sim.Tick(s.done) }

// Elapsed returns the accumulated scheduler time, excluding dropped time.
func (s *Scheduler) Elapsed() time.Duration { return s.t }

// Stats returns a copy of the scheduler counters.
func (s *Scheduler) Stats() Stats { return s.stats }

// Reset restarts the scheduler with tick as the last completed tick and zero
// accumulated time; counters are kept.
func (s *Scheduler) Reset(tick sim.Tick) {
	s.start = tick
	s.t = 0
	s.done = 0
}

// Advance adds elapsed time and returns the number of steps that are now due,
// at most MaxStepsPerUpdate. The steps are marked completed; the caller runs
// ticks Tick()-n+1 through Tick(). Negative elapsed counts as zero.
func (s *Scheduler) Advance(elapsed time.Duration) int {
	if elapsed < 0 {
		elapsed = 0
	}
	s.stats.Updates++
	s.stats.LastFrame = elapsed
	if elapsed > s.stats.MaxFrame {
		s.stats.MaxFrame = elapsed
	}
	if elapsed > s.slow {
		s.stats.SlowFrames++
	}
	s.t += elapsed
	due := s.rate.Count(s.t)
	n := due - s.done
	if n > uint64(s.maxSteps) {
		target := s.done + uint64(s.maxSteps)
		newT := s.rate.At(target) + (s.t - s.rate.At(due))
		if s.rate.Count(newT) > target {
			newT = s.rate.At(target+1) - 1
		}
		s.stats.Overruns++
		s.stats.DroppedTicks += n - uint64(s.maxSteps)
		s.stats.DroppedTime += s.t - newT
		s.t = newT
		n = uint64(s.maxSteps)
	}
	s.done += n
	s.stats.Steps += n
	if int(n) > s.stats.MaxStepsInUpdate {
		s.stats.MaxStepsInUpdate = int(n)
	}
	return int(n)
}

// Run advances by elapsed and calls step for every tick that became due, in
// order. It returns the number of steps executed.
func (s *Scheduler) Run(elapsed time.Duration, step func(t sim.Tick)) int {
	n := s.Advance(elapsed)
	first := s.Tick() - sim.Tick(n) + 1
	for i := 0; i < n; i++ {
		step(first + sim.Tick(i))
	}
	return n
}

// Step manually completes one step regardless of elapsed time and returns
// the produced tick. Accumulated time is moved forward to that step's due
// time so later Advance calls do not produce it again.
func (s *Scheduler) Step() sim.Tick {
	s.done++
	s.stats.ManualSteps++
	if at := s.rate.At(s.done); s.t < at {
		s.t = at
	}
	return s.Tick()
}

// Alpha returns the fraction in [0, 1) of the next step period that has
// elapsed, for interpolating rendered state between ticks.
func (s *Scheduler) Alpha() float64 {
	cur := s.rate.At(s.done)
	next := s.rate.At(s.done + 1)
	if next <= cur || s.t <= cur {
		return 0
	}
	a := float64(s.t-cur) / float64(next-cur)
	if a >= 1 {
		return 1 - 1e-12
	}
	return a
}

// UntilNext returns the time remaining until the next step becomes due, or 0
// when it is already due.
func (s *Scheduler) UntilNext() time.Duration {
	d := s.rate.At(s.done+1) - s.t
	if d < 0 {
		return 0
	}
	return d
}
