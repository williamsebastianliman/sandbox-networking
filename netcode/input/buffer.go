package input

import (
	"fmt"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/netcode/stats"
)

// AddResult is the outcome of adding a command to a server Buffer.
type AddResult uint8

// Add results.
const (
	// Accepted means the command was stored.
	Accepted AddResult = iota
	// Duplicate means a command for the tick was already received; the first wins.
	Duplicate
	// Late means the first copy of the command arrived after its tick was simulated.
	Late
	// TooFarFuture means the tick is beyond the accepted future window.
	TooFarFuture
)

// String returns the result name.
func (r AddResult) String() string {
	switch r {
	case Accepted:
		return "accepted"
	case Duplicate:
		return "duplicate"
	case Late:
		return "late"
	case TooFarFuture:
		return "too-far-future"
	}
	return fmt.Sprintf("AddResult(%d)", uint8(r))
}

// BufferConfig configures a server Buffer. Zero fields select defaults.
type BufferConfig[I any] struct {
	// MaxFutureTicks is how far ahead of the last simulated tick a command
	// may be; it also sizes the buffer. Default 32.
	MaxFutureTicks int
	// Policy selects the missing-input behaviour.
	Policy sim.MissingInputPolicy
	// MissingTimeout is the number of consecutive missing ticks for which
	// MissingRepeatLast repeats the last input before switching to neutral;
	// default 15.
	MissingTimeout int
	// DisconnectTimeout is the number of consecutive missing ticks after
	// which neutral input is used under every policy; default 120.
	DisconnectTimeout int
	// Neutral is the input used when no input is available.
	Neutral I
	// Predict synthesises an input for MissingCustom from the last real
	// input and the number of consecutive missed ticks; nil means neutral.
	Predict func(last I, missed int) I
	// SlackWindow is the number of slack samples summarised; default 32.
	SlackWindow int
}

// BufferStats reports server input buffer counters.
type BufferStats struct {
	// Received is the number of Add calls.
	Received uint64
	// Accepted is the number of stored commands.
	Accepted uint64
	// Duplicates is the number of commands ignored as duplicates.
	Duplicates uint64
	// Late is the number of commands rejected as late.
	Late uint64
	// TooFarFuture is the number of commands rejected as too far ahead.
	TooFarFuture uint64
	// Consumed is the number of consumed ticks.
	Consumed uint64
	// Missing is the number of consumed ticks without a command.
	Missing uint64
	// Skipped is the number of ticks passed over by a non-consecutive Consume.
	Skipped uint64
	// Repeated is the number of missing ticks filled by repeating the last input.
	Repeated uint64
	// Predicted is the number of missing ticks filled by the custom callback.
	Predicted uint64
	// Neutral is the number of missing ticks filled with neutral input.
	Neutral uint64
	// Buffered is the number of stored, not yet consumed commands.
	Buffered int
	// MaxBuffered is the largest observed Buffered.
	MaxBuffered int
	// MissedStreak is the current number of consecutive missing ticks.
	MissedStreak int
}

// Slack summarises command slack: how many ticks before its execution the
// newest command arrived; negative values mean it arrived late.
type Slack struct {
	// Last is the most recent sample.
	Last float64
	// Min is the smallest sample in the window.
	Min float64
	// Mean is the window mean.
	Mean float64
	// Samples is the number of samples in the window.
	Samples int
}

// slot is one buffered command.
type slot[I any] struct {
	tick  sim.Tick
	input I
	ok    bool
}

// Buffer is the server-side per-player input buffer keyed by tick. Memory is
// bounded by MaxFutureTicks; ticks at or before the last simulated tick are
// late and ticks beyond last+MaxFutureTicks are rejected.
type Buffer[I any] struct {
	cfg       BufferConfig[I]
	slots     []slot[I]
	received  []sim.Tick
	last      sim.Tick
	highest   sim.Tick
	contig    sim.Tick
	lastInput I
	hasLast   bool
	missed    int
	connected bool
	count     int
	slack     *stats.Window
	stats     BufferStats
}

// NewBuffer returns a Buffer whose last simulated tick is start.
func NewBuffer[I any](cfg BufferConfig[I], start sim.Tick) *Buffer[I] {
	if cfg.MaxFutureTicks <= 0 {
		cfg.MaxFutureTicks = 32
	}
	if cfg.MissingTimeout <= 0 {
		cfg.MissingTimeout = 15
	}
	if cfg.DisconnectTimeout <= 0 {
		cfg.DisconnectTimeout = 120
	}
	if cfg.SlackWindow <= 0 {
		cfg.SlackWindow = 32
	}
	return &Buffer[I]{
		cfg:       cfg,
		slots:     make([]slot[I], cfg.MaxFutureTicks),
		received:  make([]sim.Tick, 4*cfg.MaxFutureTicks),
		last:      start,
		highest:   start,
		contig:    start,
		connected: true,
		slack:     stats.NewWindow(cfg.SlackWindow),
	}
}

// slotFor returns the ring slot for tick.
func (b *Buffer[I]) slotFor(tick sim.Tick) *slot[I] {
	return &b.slots[uint64(tick)%uint64(len(b.slots))]
}

// Add offers the command for tick and returns how it was handled. A command
// newer than every previous one also records a command-slack sample.
func (b *Buffer[I]) Add(tick sim.Tick, in I) AddResult {
	b.stats.Received++
	if tick > b.last+sim.Tick(b.cfg.MaxFutureTicks) {
		b.stats.TooFarFuture++
		return TooFarFuture
	}
	if tick > b.highest {
		b.highest = tick
		b.slack.Add(float64(tick) - float64(b.last+1))
	}
	if tick <= b.last {
		if b.received[int(tick%sim.Tick(len(b.received)))] == tick {
			b.stats.Duplicates++
			return Duplicate
		}
		b.stats.Late++
		return Late
	}
	s := b.slotFor(tick)
	if s.ok && s.tick == tick {
		b.stats.Duplicates++
		return Duplicate
	}
	*s = slot[I]{tick: tick, input: in, ok: true}
	b.received[int(tick%sim.Tick(len(b.received)))] = tick
	b.count++
	if b.count > b.stats.MaxBuffered {
		b.stats.MaxBuffered = b.count
	}
	b.stats.Accepted++
	b.extendContig()
	return Accepted
}

// extendContig advances the contiguous acknowledgment tick over stored commands.
func (b *Buffer[I]) extendContig() {
	for {
		next := b.contig + 1
		if next <= b.last {
			b.contig = b.last
			continue
		}
		s := b.slotFor(next)
		if !s.ok || s.tick != next {
			return
		}
		b.contig = next
	}
}

// Consume returns the input for tick, which must be after the last consumed
// tick, and whether it was synthesised because the command was missing.
// Intermediate ticks are discarded. Missing inputs follow the configured
// policy; disconnected players and streaks beyond DisconnectTimeout get
// neutral input. Calling with a tick that is not after the last consumed
// tick returns neutral input and true without changing state.
func (b *Buffer[I]) Consume(tick sim.Tick) (I, bool) {
	if tick <= b.last {
		return b.cfg.Neutral, true
	}
	for t := b.last + 1; t < tick; t++ {
		if s := b.slotFor(t); s.ok && s.tick == t {
			s.ok = false
			b.count--
		}
		b.stats.Skipped++
	}
	b.last = tick
	b.stats.Consumed++
	if b.contig < tick {
		b.contig = tick
	}
	s := b.slotFor(tick)
	if s.ok && s.tick == tick {
		in := s.input
		*s = slot[I]{}
		b.count--
		b.extendContig()
		if !b.connected {
			b.stats.Neutral++
			return b.cfg.Neutral, true
		}
		b.missed = 0
		b.lastInput = in
		b.hasLast = true
		return in, false
	}
	b.extendContig()
	b.missed++
	b.stats.Missing++
	return b.fallback(), true
}

// fallback returns the synthesised input for the current missing streak.
func (b *Buffer[I]) fallback() I {
	if !b.connected || b.missed > b.cfg.DisconnectTimeout || !b.hasLast {
		b.stats.Neutral++
		return b.cfg.Neutral
	}
	switch b.cfg.Policy {
	case sim.MissingRepeatLast:
		if b.missed <= b.cfg.MissingTimeout {
			b.stats.Repeated++
			return b.lastInput
		}
	case sim.MissingCustom:
		if b.cfg.Predict != nil {
			b.stats.Predicted++
			return b.cfg.Predict(b.lastInput, b.missed)
		}
	}
	b.stats.Neutral++
	return b.cfg.Neutral
}

// SetConnected marks the player connected or disconnected; disconnected
// players always receive neutral input.
func (b *Buffer[I]) SetConnected(connected bool) { b.connected = connected }

// Connected reports whether the player is marked connected.
func (b *Buffer[I]) Connected() bool { return b.connected }

// Ack returns the highest tick such that every tick up to it was received
// or already consumed; clients prune their history with it.
func (b *Buffer[I]) Ack() sim.Tick { return b.contig }

// LastConsumed returns the last consumed tick.
func (b *Buffer[I]) LastConsumed() sim.Tick { return b.last }

// Highest returns the highest tick ever offered to Add.
func (b *Buffer[I]) Highest() sim.Tick { return b.highest }

// MissedStreak returns the number of consecutive missing ticks.
func (b *Buffer[I]) MissedStreak() int { return b.missed }

// Len returns the number of buffered commands.
func (b *Buffer[I]) Len() int { return b.count }

// Slack returns the command-slack summary for feedback to the client.
func (b *Buffer[I]) Slack() Slack {
	return Slack{Last: b.slack.Last(), Min: b.slack.Min(), Mean: b.slack.Mean(), Samples: b.slack.Len()}
}

// Stats returns the buffer counters.
func (b *Buffer[I]) Stats() BufferStats {
	s := b.stats
	s.Buffered = b.count
	s.MissedStreak = b.missed
	return s
}
