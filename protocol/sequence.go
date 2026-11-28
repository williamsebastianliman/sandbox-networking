package protocol

import (
	"time"
)

// AckBitsWindow is the number of sequences before Ack covered by AckBits.
const AckBitsWindow = 32

// SeqLess reports whether a precedes b in RFC 1982 serial arithmetic over
// uint32. Sequences exactly 2^31 apart are incomparable and SeqLess reports
// false in both directions.
func SeqLess(a, b uint32) bool { return a != b && b-a < 1<<31 }

// SeqGreater reports whether a follows b in serial arithmetic.
func SeqGreater(a, b uint32) bool { return SeqLess(b, a) }

// SeqDiff returns the signed serial distance a-b. The result is meaningful
// only when the true distance is below 2^31.
func SeqDiff(a, b uint32) int32 { return int32(a - b) }

// SeqClass classifies a received sequence number.
type SeqClass uint8

// Sequence classifications.
const (
	// SeqNew is newer than every sequence seen so far.
	SeqNew SeqClass = iota + 1
	// SeqOutOfOrder is older than the newest sequence but inside the window and not seen before.
	SeqOutOfOrder
	// SeqDuplicate was already received.
	SeqDuplicate
	// SeqStale is older than the window; whether it is a duplicate is unknown.
	SeqStale
)

// String returns the class name.
func (c SeqClass) String() string {
	switch c {
	case SeqNew:
		return "new"
	case SeqOutOfOrder:
		return "out-of-order"
	case SeqDuplicate:
		return "duplicate"
	case SeqStale:
		return "stale"
	}
	return "invalid"
}

// Accepted reports whether a packet of this class is not a known duplicate.
func (c SeqClass) Accepted() bool { return c == SeqNew || c == SeqOutOfOrder || c == SeqStale }

// ReceiveStats counts sequence classifications.
type ReceiveStats struct {
	// New counts SeqNew observations.
	New uint64
	// OutOfOrder counts SeqOutOfOrder observations.
	OutOfOrder uint64
	// Duplicate counts SeqDuplicate observations.
	Duplicate uint64
	// Stale counts SeqStale observations.
	Stale uint64
}

// ReceiveWindow tracks received sequence numbers of one channel direction,
// classifies each incoming sequence and produces Ack and AckBits. It is not
// safe for concurrent use.
type ReceiveWindow struct {
	size    uint32
	bits    []uint64
	latest  uint32
	started bool
	stats   ReceiveStats
}

// DefaultReceiveWindow is the default receive window size.
const DefaultReceiveWindow = 1024

// NewReceiveWindow returns a window remembering the last size sequences.
// size is rounded up to a power of two in [64, 65536]; 0 selects the default.
func NewReceiveWindow(size int) *ReceiveWindow {
	if size <= 0 {
		size = DefaultReceiveWindow
	}
	n := 64
	for n < size && n < 1<<16 {
		n <<= 1
	}
	return &ReceiveWindow{size: uint32(n), bits: make([]uint64, n/64)}
}

// Size returns the window size.
func (w *ReceiveWindow) Size() int { return int(w.size) }

// mark sets the bit for seq.
func (w *ReceiveWindow) mark(seq uint32) {
	i := seq & (w.size - 1)
	w.bits[i>>6] |= 1 << (i & 63)
}

// clear clears the bit for seq.
func (w *ReceiveWindow) clear(seq uint32) {
	i := seq & (w.size - 1)
	w.bits[i>>6] &^= 1 << (i & 63)
}

// has reports whether the bit for seq is set.
func (w *ReceiveWindow) has(seq uint32) bool {
	i := seq & (w.size - 1)
	return w.bits[i>>6]&(1<<(i&63)) != 0
}

// Classify returns the class seq would receive without recording it.
func (w *ReceiveWindow) Classify(seq uint32) SeqClass {
	if !w.started {
		return SeqNew
	}
	if seq == w.latest {
		return SeqDuplicate
	}
	if SeqGreater(seq, w.latest) {
		return SeqNew
	}
	if !SeqLess(seq, w.latest) {
		return SeqStale
	}
	if w.latest-seq >= w.size {
		return SeqStale
	}
	if w.has(seq) {
		return SeqDuplicate
	}
	return SeqOutOfOrder
}

// Observe classifies seq, records it and returns the class.
func (w *ReceiveWindow) Observe(seq uint32) SeqClass {
	c := w.Classify(seq)
	switch c {
	case SeqNew:
		if !w.started {
			w.started = true
		} else {
			d := seq - w.latest
			if d >= w.size {
				clear(w.bits)
			} else {
				for s := w.latest + 1; s != seq; s++ {
					w.clear(s)
				}
			}
		}
		w.latest = seq
		w.mark(seq)
		w.stats.New++
	case SeqOutOfOrder:
		w.mark(seq)
		w.stats.OutOfOrder++
	case SeqDuplicate:
		w.stats.Duplicate++
	case SeqStale:
		w.stats.Stale++
	}
	return c
}

// Ack returns the newest received sequence, the AckBits for the 32
// sequences before it, and whether anything was received.
func (w *ReceiveWindow) Ack() (ack, bits uint32, ok bool) {
	if !w.started {
		return 0, 0, false
	}
	for i := uint32(0); i < AckBitsWindow; i++ {
		if w.has(w.latest - 1 - i) {
			bits |= 1 << i
		}
	}
	return w.latest, bits, true
}

// Latest returns the newest received sequence and whether any was received.
func (w *ReceiveWindow) Latest() (uint32, bool) { return w.latest, w.started }

// Stats returns classification counters.
func (w *ReceiveWindow) Stats() ReceiveStats { return w.stats }

// Reset forgets all received sequences and counters.
func (w *ReceiveWindow) Reset() {
	clear(w.bits)
	w.started = false
	w.latest = 0
	w.stats = ReceiveStats{}
}

// RTTEstimator maintains smoothed round-trip time statistics following
// RFC 6298 (alpha 1/8, beta 1/4). The zero value is ready to use.
type RTTEstimator struct {
	srtt    time.Duration
	rttvar  time.Duration
	min     time.Duration
	latest  time.Duration
	samples uint64
}

// Update adds a round-trip sample; negative samples are ignored.
func (e *RTTEstimator) Update(sample time.Duration) {
	if sample < 0 {
		return
	}
	e.latest = sample
	if e.samples == 0 {
		e.srtt = sample
		e.rttvar = sample / 2
		e.min = sample
	} else {
		diff := e.srtt - sample
		if diff < 0 {
			diff = -diff
		}
		e.rttvar = (3*e.rttvar + diff) / 4
		e.srtt = (7*e.srtt + sample) / 8
		if sample < e.min {
			e.min = sample
		}
	}
	e.samples++
}

// Smoothed returns the smoothed RTT, 0 before the first sample.
func (e RTTEstimator) Smoothed() time.Duration { return e.srtt }

// Variation returns the RTT mean deviation estimate.
func (e RTTEstimator) Variation() time.Duration { return e.rttvar }

// Min returns the smallest sample.
func (e RTTEstimator) Min() time.Duration { return e.min }

// Latest returns the most recent sample.
func (e RTTEstimator) Latest() time.Duration { return e.latest }

// Samples returns the number of samples.
func (e RTTEstimator) Samples() uint64 { return e.samples }

// AckedPacket describes a sent packet confirmed by an acknowledgment.
type AckedPacket struct {
	// Seq is the packet sequence.
	Seq uint32
	// SentAt is the send time.
	SentAt time.Time
	// Size is the size recorded at send time.
	Size int
	// RTT is the round-trip sample, the time between send and acknowledgment.
	RTT time.Duration
}

// SendStats counts sender-side outcomes.
type SendStats struct {
	// Sent counts recorded packets.
	Sent uint64
	// Acked counts acknowledged packets.
	Acked uint64
	// Lost counts packets declared lost.
	Lost uint64
}

type sendSlot struct {
	seq     uint32
	sentAt  time.Time
	size    int
	pending bool
}

// SendTracker records sent packets of one channel direction, matches
// incoming Ack/AckBits against them, produces RTT samples and estimates loss
// over a sliding window of resolved packets. A packet is declared lost when
// it falls more than AckBitsWindow behind an acknowledged sequence, when it
// is evicted by capacity, or when Expire finds it older than a timeout.
// It is not safe for concurrent use.
type SendTracker struct {
	next     uint32
	base     uint32
	slots    []sendSlot
	mask     uint32
	rtt      RTTEstimator
	outcomes []bool
	outIdx   int
	outCount int
	outLost  int
	stats    SendStats
}

// Default send tracker sizes.
const (
	// DefaultSendCapacity is the default number of tracked in-flight packets.
	DefaultSendCapacity = 1024
	// DefaultLossWindow is the default number of resolved packets in the loss estimate.
	DefaultLossWindow = 256
)

// NewSendTracker returns a tracker for up to capacity in-flight packets
// (rounded up to a power of two, minimum 64) and a loss window of
// lossWindow resolved packets. Zero values select the defaults. The first
// sequence is 0.
func NewSendTracker(capacity, lossWindow int) *SendTracker {
	if capacity <= 0 {
		capacity = DefaultSendCapacity
	}
	n := 64
	for n < capacity && n < 1<<20 {
		n <<= 1
	}
	if lossWindow <= 0 {
		lossWindow = DefaultLossWindow
	}
	return &SendTracker{slots: make([]sendSlot, n), mask: uint32(n - 1), outcomes: make([]bool, lossWindow)}
}

// NextSequence returns the sequence the next OnSent call will record.
func (t *SendTracker) NextSequence() uint32 { return t.next }

// OnSent records a packet sent at time at with size bytes under the next
// sequence and returns that sequence.
func (t *SendTracker) OnSent(at time.Time, size int) uint32 {
	seq := t.next
	s := &t.slots[seq&t.mask]
	if s.pending {
		s.pending = false
		t.resolve(false)
	}
	*s = sendSlot{seq: seq, sentAt: at, size: size, pending: true}
	t.next++
	if t.next-t.base > uint32(len(t.slots)) {
		t.base = t.next - uint32(len(t.slots))
	}
	return seq
}

// resolve records the outcome of one packet in the loss window.
func (t *SendTracker) resolve(acked bool) {
	if acked {
		t.stats.Acked++
	} else {
		t.stats.Lost++
	}
	if t.outCount == len(t.outcomes) {
		if !t.outcomes[t.outIdx] {
			t.outLost--
		}
	} else {
		t.outCount++
	}
	t.outcomes[t.outIdx] = acked
	if !acked {
		t.outLost++
	}
	t.outIdx = (t.outIdx + 1) % len(t.outcomes)
}

// ackOne acknowledges seq if it is pending and appends it to dst.
func (t *SendTracker) ackOne(seq uint32, now time.Time, dst []AckedPacket) []AckedPacket {
	s := &t.slots[seq&t.mask]
	if !s.pending || s.seq != seq {
		return dst
	}
	s.pending = false
	rtt := now.Sub(s.sentAt)
	t.rtt.Update(rtt)
	t.resolve(true)
	return append(dst, AckedPacket{Seq: seq, SentAt: s.sentAt, Size: s.size, RTT: rtt})
}

// OnAck processes a received Ack and AckBits at time now, appends every newly
// acknowledged packet to dst and returns it. Acknowledgments for sequences
// never sent are ignored. Pending packets that can no longer be acknowledged
// are declared lost.
func (t *SendTracker) OnAck(ack, ackBits uint32, now time.Time, dst []AckedPacket) []AckedPacket {
	if !SeqLess(ack, t.next) {
		return dst
	}
	dst = t.ackOne(ack, now, dst)
	for i := uint32(0); i < AckBitsWindow; i++ {
		if ackBits&(1<<i) != 0 {
			dst = t.ackOne(ack-1-i, now, dst)
		}
	}
	horizon := ack - AckBitsWindow
	for t.base != t.next && SeqLess(t.base, horizon) {
		s := &t.slots[t.base&t.mask]
		if s.pending && s.seq == t.base {
			s.pending = false
			t.resolve(false)
		}
		t.base++
	}
	t.advanceBase()
	return dst
}

// advanceBase skips resolved packets at the start of the in-flight range.
func (t *SendTracker) advanceBase() {
	for t.base != t.next {
		s := &t.slots[t.base&t.mask]
		if s.pending && s.seq == t.base {
			return
		}
		t.base++
	}
}

// Expire declares lost every pending packet sent more than timeout before
// now and returns how many were declared lost.
func (t *SendTracker) Expire(now time.Time, timeout time.Duration) int {
	n := 0
	for seq := t.base; seq != t.next; seq++ {
		s := &t.slots[seq&t.mask]
		if s.pending && s.seq == seq && now.Sub(s.sentAt) > timeout {
			s.pending = false
			t.resolve(false)
			n++
		}
	}
	t.advanceBase()
	return n
}

// Pending returns the number of packets awaiting acknowledgment.
func (t *SendTracker) Pending() int {
	n := 0
	for seq := t.base; seq != t.next; seq++ {
		s := &t.slots[seq&t.mask]
		if s.pending && s.seq == seq {
			n++
		}
	}
	return n
}

// LossRate returns the fraction of lost packets among the most recently
// resolved packets, 0 when none are resolved.
func (t *SendTracker) LossRate() float64 {
	if t.outCount == 0 {
		return 0
	}
	return float64(t.outLost) / float64(t.outCount)
}

// RTT returns a copy of the round-trip estimator.
func (t *SendTracker) RTT() RTTEstimator { return t.rtt }

// Stats returns sender counters.
func (t *SendTracker) Stats() SendStats { return t.stats }
