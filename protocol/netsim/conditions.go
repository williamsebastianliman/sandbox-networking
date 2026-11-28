// Package netsim simulates network conditions deterministically.
//
// A Link is a one-direction pipe of byte slices that applies latency,
// jitter, random loss, Gilbert-Elliott burst loss, duplication, reordering,
// temporary disconnection and a bandwidth limit. Packets become visible only
// once the clock reaches their delivery time, so with clock.Manual a test
// controls delivery exactly. All randomness comes from a seeded PCG source:
// the same seed, conditions and send sequence yield the same delivery
// pattern.
//
// Network builds on the same machinery to implement the transport.Network,
// Listener, Conn and PacketConn interfaces with in-memory addresses, so the
// session layer can run end to end under simulated conditions.
package netsim

import (
	"math/rand/v2"
	"time"
)

// GilbertElliott configures two-state burst loss. The channel is either
// good or bad; before each packet it moves good to bad with probability
// PGoodToBad and bad to good with probability PBadToGood. Packets are lost
// with Conditions.Loss in the good state and with BadLoss in the bad state.
// The model is disabled when PGoodToBad is zero.
type GilbertElliott struct {
	// PGoodToBad is the per-packet probability of entering the bad state.
	PGoodToBad float64
	// PBadToGood is the per-packet probability of leaving the bad state.
	PBadToGood float64
	// BadLoss is the loss probability in the bad state.
	BadLoss float64
}

// Window is a closed-open interval of clock time.
type Window struct {
	// Start is the first instant of the window.
	Start time.Time
	// End is the first instant after the window.
	End time.Time
}

// Contains reports whether t lies in [Start, End).
func (w Window) Contains(t time.Time) bool { return !t.Before(w.Start) && t.Before(w.End) }

// Conditions describes the behaviour of a link.
type Conditions struct {
	// Latency is the base one-way delay.
	Latency time.Duration
	// Jitter adds a uniformly distributed delay in [0, Jitter]. Without
	// reordering, jitter never reorders packets.
	Jitter time.Duration
	// Loss is the independent loss probability (good state when Burst is enabled).
	Loss float64
	// Burst enables Gilbert-Elliott burst loss.
	Burst GilbertElliott
	// Duplicate is the probability that a delivered packet is delivered twice.
	Duplicate float64
	// Reorder is the probability that a packet is held back by ReorderDelay,
	// letting later packets overtake it.
	Reorder float64
	// ReorderDelay is the extra delay of reordered packets (default max(Latency, 10ms)).
	ReorderDelay time.Duration
	// Bandwidth limits throughput in bytes per second (0 is unlimited).
	Bandwidth int64
	// QueueBytes bounds bytes waiting for serialisation under Bandwidth;
	// excess packets are dropped (0 is unbounded).
	QueueBytes int
	// Down drops every packet while true.
	Down bool
	// DownWindows drop every packet sent inside any window.
	DownWindows []Window
}

// LinkStats counts link events.
type LinkStats struct {
	// Sent counts packets offered to the link.
	Sent uint64
	// Delivered counts packets handed to the receiver, duplicates included.
	Delivered uint64
	// Dropped counts packets dropped for any reason.
	Dropped uint64
	// DroppedLoss counts packets dropped by random loss in the good state.
	DroppedLoss uint64
	// DroppedBurst counts packets dropped in the Gilbert-Elliott bad state.
	DroppedBurst uint64
	// DroppedDown counts packets dropped while the link was down.
	DroppedDown uint64
	// DroppedQueue counts packets dropped by the bandwidth queue limit.
	DroppedQueue uint64
	// Duplicated counts extra copies scheduled.
	Duplicated uint64
	// Reordered counts packets held back for reordering.
	Reordered uint64
	// BytesSent counts bytes offered to the link.
	BytesSent uint64
	// BytesDelivered counts bytes handed to the receiver.
	BytesDelivered uint64
}

// add accumulates o into s.
func (s *LinkStats) add(o LinkStats) {
	s.Sent += o.Sent
	s.Delivered += o.Delivered
	s.Dropped += o.Dropped
	s.DroppedLoss += o.DroppedLoss
	s.DroppedBurst += o.DroppedBurst
	s.DroppedDown += o.DroppedDown
	s.DroppedQueue += o.DroppedQueue
	s.Duplicated += o.Duplicated
	s.Reordered += o.Reordered
	s.BytesSent += o.BytesSent
	s.BytesDelivered += o.BytesDelivered
}

// shaper decides the fate and delivery times of packets of one flow. It is
// not safe for concurrent use.
type shaper struct {
	cond        Conditions
	rng         *rand.Rand
	reliable    bool
	bad         bool
	bwFree      time.Time
	lastInOrder time.Time
	stats       LinkStats
}

// newShaper returns a shaper seeded with seed.
func newShaper(seed uint64, c Conditions, reliable bool) *shaper {
	return &shaper{cond: c, rng: rand.New(rand.NewPCG(seed, seed^0x9E3779B97F4A7C15)), reliable: reliable}
}

// downUntil returns the end of the down window containing t, if any.
func (s *shaper) downUntil(t time.Time) (time.Time, bool) {
	var end time.Time
	found := false
	for _, w := range s.cond.DownWindows {
		if w.Contains(t) && w.End.After(end) {
			end = w.End
			found = true
		}
	}
	return end, found
}

// jitter returns a uniform delay in [0, Jitter].
func (s *shaper) jitter() time.Duration {
	if s.cond.Jitter <= 0 {
		return 0
	}
	return time.Duration(s.rng.Int64N(int64(s.cond.Jitter) + 1))
}

// serialize applies the bandwidth limit and returns when the packet leaves
// the sender, or false when the queue limit drops it.
func (s *shaper) serialize(now time.Time, size int) (time.Time, bool) {
	if s.cond.Bandwidth <= 0 {
		return now, true
	}
	start := now
	if s.bwFree.After(start) {
		start = s.bwFree
	}
	if !s.reliable && s.cond.QueueBytes > 0 {
		backlog := float64(start.Sub(now)) * float64(s.cond.Bandwidth) / float64(time.Second)
		if int(backlog)+size > s.cond.QueueBytes {
			return time.Time{}, false
		}
	}
	ser := time.Duration(float64(size) * float64(time.Second) / float64(s.cond.Bandwidth))
	s.bwFree = start.Add(ser)
	return s.bwFree, true
}

// plan schedules a packet of size bytes sent at now and returns its
// delivery times (zero, one or two entries).
func (s *shaper) plan(now time.Time, size int) []time.Time {
	s.stats.Sent++
	s.stats.BytesSent += uint64(size)
	if s.reliable {
		return s.planReliable(now, size)
	}
	if _, down := s.downUntil(now); down || s.cond.Down {
		s.stats.Dropped++
		s.stats.DroppedDown++
		return nil
	}
	loss := s.cond.Loss
	burst := false
	if s.cond.Burst.PGoodToBad > 0 {
		if s.bad {
			if s.rng.Float64() < s.cond.Burst.PBadToGood {
				s.bad = false
			}
		} else if s.rng.Float64() < s.cond.Burst.PGoodToBad {
			s.bad = true
		}
		if s.bad {
			loss = s.cond.Burst.BadLoss
			burst = true
		}
	}
	if loss > 0 && s.rng.Float64() < loss {
		s.stats.Dropped++
		if burst {
			s.stats.DroppedBurst++
		} else {
			s.stats.DroppedLoss++
		}
		return nil
	}
	base, ok := s.serialize(now, size)
	if !ok {
		s.stats.Dropped++
		s.stats.DroppedQueue++
		return nil
	}
	at := base.Add(s.cond.Latency + s.jitter())
	if s.cond.Reorder > 0 && s.rng.Float64() < s.cond.Reorder {
		d := s.cond.ReorderDelay
		if d <= 0 {
			d = max(s.cond.Latency, 10*time.Millisecond)
		}
		at = at.Add(d)
		s.stats.Reordered++
	} else {
		if at.Before(s.lastInOrder) {
			at = s.lastInOrder
		}
		s.lastInOrder = at
	}
	out := []time.Time{at}
	if s.cond.Duplicate > 0 && s.rng.Float64() < s.cond.Duplicate {
		out = append(out, at.Add(s.jitter()))
		s.stats.Duplicated++
	}
	return out
}

// planReliable schedules an ordered, lossless packet. Down windows delay
// delivery until the window ends instead of dropping.
func (s *shaper) planReliable(now time.Time, size int) []time.Time {
	start := now
	for {
		end, down := s.downUntil(start)
		if !down {
			break
		}
		start = end
	}
	base, _ := s.serialize(start, size)
	at := base.Add(s.cond.Latency + s.jitter())
	if at.Before(s.lastInOrder) {
		at = s.lastInOrder
	}
	s.lastInOrder = at
	return []time.Time{at}
}
