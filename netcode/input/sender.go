// Package input implements tick-addressed input handling for both sides of
// a client-predicted simulation. The client side keeps a bounded history of
// per-tick commands and builds redundant batches of every unacknowledged
// command, and tracks one-shot events that are resent until acknowledged or
// expired. The server side keeps a bounded per-player buffer keyed by tick
// with late and too-far-future rejection, duplicate suppression,
// missing-input policies and command-slack measurement, and an event buffer
// that executes each one-shot event at most once and produces
// acknowledgments. Input ticks are simulation ticks, unrelated to transport
// packet sequence numbers. None of the types are safe for concurrent use.
package input

import (
	"errors"
	"math"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
)

// Command is the continuous input for one simulation tick.
type Command[I any] struct {
	// Tick is the simulation tick the input applies to.
	Tick sim.Tick
	// Input is the game-defined input value.
	Input I
}

// ErrTickOrder reports a command whose tick is not after the newest recorded tick.
var ErrTickOrder = errors.New("input: command tick not increasing")

// SenderConfig configures a Sender. Zero fields select defaults.
type SenderConfig struct {
	// Capacity is the number of retained commands; default 256.
	Capacity int
	// MaxCommands is the largest number of commands in one batch; default 8.
	MaxCommands int
	// MaxAge excludes commands more than MaxAge ticks older than the newest
	// one; default 60.
	MaxAge sim.Tick
	// Adaptive sizes the batch window from the loss estimate set by SetLoss.
	Adaptive bool
	// MinCommands is the smallest adaptive window; default 2.
	MinCommands int
	// TicksPerPacket is the number of new ticks per packet used by the
	// adaptive window; default 2 (60 Hz simulation, 30 Hz send).
	TicksPerPacket int
	// TargetLossProbability is the accepted probability that a command is
	// lost in every packet carrying it, for the adaptive window; default 0.001.
	TargetLossProbability float64
}

// withDefaults returns c with zero fields replaced by defaults.
func (c SenderConfig) withDefaults() SenderConfig {
	if c.Capacity <= 0 {
		c.Capacity = 256
	}
	if c.MaxCommands <= 0 {
		c.MaxCommands = 8
	}
	if c.MaxAge == 0 {
		c.MaxAge = 60
	}
	if c.MinCommands <= 0 {
		c.MinCommands = 2
	}
	if c.MinCommands > c.MaxCommands {
		c.MinCommands = c.MaxCommands
	}
	if c.TicksPerPacket <= 0 {
		c.TicksPerPacket = 2
	}
	if !(c.TargetLossProbability > 0) || c.TargetLossProbability >= 1 {
		c.TargetLossProbability = 0.001
	}
	return c
}

// SenderStats reports client command history counters.
type SenderStats struct {
	// Recorded is the number of recorded commands.
	Recorded uint64
	// Batches is the number of built batches.
	Batches uint64
	// CommandsSent is the total number of commands placed in batches.
	CommandsSent uint64
	// Resent is the number of commands placed in a batch more than once.
	Resent uint64
	// Overflowed is the number of unacknowledged commands evicted by capacity.
	Overflowed uint64
	// Acked is the highest acknowledged tick.
	Acked sim.Tick
	// Unacked is the number of retained unacknowledged commands.
	Unacked int
	// Window is the current batch window size.
	Window int
}

// entry is one retained command with its send count.
type entry[I any] struct {
	cmd   Command[I]
	sends uint32
}

// Sender is the client-side command history. It records one command per
// predicted tick and builds redundant batches containing every
// unacknowledged command inside the redundancy window, oldest first.
type Sender[I any] struct {
	cfg    SenderConfig
	buf    []entry[I]
	head   int
	n      int
	acked  sim.Tick
	newest sim.Tick
	loss   float64
	stats  SenderStats
}

// NewSender returns a Sender configured by cfg with defaults applied.
func NewSender[I any](cfg SenderConfig) *Sender[I] {
	cfg = cfg.withDefaults()
	return &Sender[I]{cfg: cfg, buf: make([]entry[I], cfg.Capacity)}
}

// Record stores input for tick, which must be greater than every previously
// recorded tick; it returns ErrTickOrder otherwise. When the history is full
// the oldest command is evicted.
func (s *Sender[I]) Record(tick sim.Tick, in I) error {
	if s.stats.Recorded > 0 && tick <= s.newest {
		return ErrTickOrder
	}
	if tick <= s.acked {
		return ErrTickOrder
	}
	if s.n == len(s.buf) {
		s.head = (s.head + 1) % len(s.buf)
		s.n--
		s.stats.Overflowed++
	}
	s.buf[(s.head+s.n)%len(s.buf)] = entry[I]{cmd: Command[I]{Tick: tick, Input: in}}
	s.n++
	s.newest = tick
	s.stats.Recorded++
	return nil
}

// at returns a pointer to the i-th retained entry, oldest first.
func (s *Sender[I]) at(i int) *entry[I] { return &s.buf[(s.head+i)%len(s.buf)] }

// Ack records that the server has received every command up to and
// including tick and prunes them. Older acknowledgments are ignored.
func (s *Sender[I]) Ack(tick sim.Tick) {
	if tick <= s.acked {
		return
	}
	s.acked = tick
	for s.n > 0 && s.at(0).cmd.Tick <= tick {
		s.head = (s.head + 1) % len(s.buf)
		s.n--
	}
}

// Acked returns the highest acknowledged tick.
func (s *Sender[I]) Acked() sim.Tick { return s.acked }

// Newest returns the newest recorded tick.
func (s *Sender[I]) Newest() sim.Tick { return s.newest }

// SetLoss sets the packet loss estimate in [0, 1] used by the adaptive window.
func (s *Sender[I]) SetLoss(p float64) {
	if math.IsNaN(p) || p < 0 {
		p = 0
	}
	if p > 1 {
		p = 1
	}
	s.loss = p
}

// Window returns the current batch window: MaxCommands, or with Adaptive
// enough commands that each one travels in ceil(ln(target)/ln(loss))
// packets, clamped to [MinCommands, MaxCommands].
func (s *Sender[I]) Window() int {
	if !s.cfg.Adaptive {
		return s.cfg.MaxCommands
	}
	copies := 1
	switch {
	case s.loss >= 1:
		copies = s.cfg.MaxCommands
	case s.loss > 0:
		copies = int(math.Ceil(math.Log(s.cfg.TargetLossProbability)/math.Log(s.loss) - 1e-9))
	}
	if copies < 1 {
		copies = 1
	}
	w := copies * s.cfg.TicksPerPacket
	if w > s.cfg.MaxCommands {
		w = s.cfg.MaxCommands
	}
	if w < s.cfg.MinCommands {
		w = s.cfg.MinCommands
	}
	return w
}

// Batch appends to dst the unacknowledged commands inside the redundancy
// window (at most Window() commands, none older than MaxAge relative to the
// newest), in ascending tick order, and returns the extended slice.
func (s *Sender[I]) Batch(dst []Command[I]) []Command[I] {
	w := s.Window()
	start := s.n
	for start > 0 && s.n-start < w {
		e := s.at(start - 1)
		if e.cmd.Tick <= s.acked || s.newest-e.cmd.Tick > s.cfg.MaxAge {
			break
		}
		start--
	}
	for i := start; i < s.n; i++ {
		e := s.at(i)
		if e.sends > 0 {
			s.stats.Resent++
		}
		e.sends++
		dst = append(dst, e.cmd)
		s.stats.CommandsSent++
	}
	s.stats.Batches++
	return dst
}

// Lookup returns the recorded input for tick and whether it is retained.
func (s *Sender[I]) Lookup(tick sim.Tick) (I, bool) {
	lo, hi := 0, s.n
	for lo < hi {
		mid := (lo + hi) / 2
		if s.at(mid).cmd.Tick < tick {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < s.n && s.at(lo).cmd.Tick == tick {
		return s.at(lo).cmd.Input, true
	}
	var zero I
	return zero, false
}

// Stats returns the sender counters.
func (s *Sender[I]) Stats() SenderStats {
	st := s.stats
	st.Acked = s.acked
	st.Unacked = s.n
	st.Window = s.Window()
	return st
}
