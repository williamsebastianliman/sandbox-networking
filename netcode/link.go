package netcode

import (
	"errors"
	"sync"
	"time"

	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
)

// Link sends protocol messages to one remote peer. Implementations must be
// safe for concurrent use and must not block for long: a full queue should
// return an error rather than stall the simulation.
type Link interface {
	// Send transmits m on channel ch.
	Send(m protocol.Message, ch protocol.Channel) error
}

// LinkStats are transport counters of one link.
type LinkStats struct {
	// PacketsSent counts transmitted frames.
	PacketsSent uint64
	// PacketsReceived counts received frames.
	PacketsReceived uint64
	// BytesSent counts transmitted bytes.
	BytesSent uint64
	// BytesReceived counts received bytes.
	BytesReceived uint64
	// Duplicates counts received duplicate datagrams.
	Duplicates uint64
	// OutOfOrder counts received out-of-order datagrams.
	OutOfOrder uint64
	// Stale counts datagrams older than the receive window.
	Stale uint64
	// Malformed counts frames that failed to decode.
	Malformed uint64
	// Loss is the estimated outbound datagram loss fraction.
	Loss float64
	// RTT is the smoothed packet-level round-trip time.
	RTT time.Duration
}

// StatsLink is implemented by links that report transport counters.
type StatsLink interface {
	// LinkStats returns the link counters.
	LinkStats() LinkStats
}

// ErrDropped reports a message dropped by a full inbox or queue.
var ErrDropped = errors.New("netcode: message dropped")

// ErrStopped reports an operation on a stopped server.
var ErrStopped = errors.New("netcode: server stopped")

// Wire encodes and decodes frames for one peer, maintaining per-channel
// sequence numbers, datagram acknowledgment state, duplicate detection and
// transport statistics. It is safe for concurrent use.
type Wire struct {
	mu      sync.Mutex
	codec   *protocol.Codec
	session uint64
	authKey []byte
	relSeq  uint32
	tracker *protocol.SendTracker
	window  *protocol.ReceiveWindow
	acked   []protocol.AckedPacket
	expired time.Time
	stats   LinkStats
}

// NewWire returns a Wire using codec for the given session id. A non-nil
// authKey adds and requires an AUTH_TAG on datagrams.
func NewWire(codec *protocol.Codec, session uint64, authKey []byte) *Wire {
	if codec == nil {
		codec = protocol.NewCodec(nil, protocol.Limits{})
	}
	return &Wire{
		codec:   codec,
		session: session,
		authKey: authKey,
		tracker: protocol.NewSendTracker(1024, 256),
		window:  protocol.NewReceiveWindow(1024),
	}
}

// Encode returns the frame for m on channel ch sent at now.
func (w *Wire) Encode(m protocol.Message, ch protocol.Channel, now time.Time) ([]byte, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	h := protocol.Header{SessionID: w.session}
	var key []byte
	if ch == protocol.ChannelUnreliable {
		h.Sequence = w.tracker.NextSequence()
		if ack, bits, ok := w.window.Ack(); ok {
			h.Flags |= protocol.FlagAckValid
			h.Ack, h.AckBits = ack, bits
		}
		key = w.authKey
	} else {
		w.relSeq++
		h.Sequence = w.relSeq
	}
	b, err := w.codec.Encode(h, m, ch, key)
	if err != nil {
		return nil, err
	}
	if ch == protocol.ChannelUnreliable {
		w.tracker.OnSent(now, len(b))
		if d := now.Sub(w.expired); d >= 100*time.Millisecond || d < 0 {
			w.tracker.Expire(now, 2*time.Second)
			w.expired = now
		}
	}
	w.stats.PacketsSent++
	w.stats.BytesSent += uint64(len(b))
	return b, nil
}

// Decode parses frame b received on channel ch at now. It returns the
// message and false when the frame must be ignored (duplicate datagram or
// skipped unknown type).
func (w *Wire) Decode(b []byte, ch protocol.Channel, now time.Time) (protocol.Message, bool, error) {
	var key []byte
	if ch == protocol.ChannelUnreliable {
		key = w.authKey
	}
	pkt, err := w.codec.Decode(b, ch, key)
	w.mu.Lock()
	defer w.mu.Unlock()
	if err != nil {
		w.stats.Malformed++
		return nil, false, err
	}
	w.stats.PacketsReceived++
	w.stats.BytesReceived += uint64(len(b))
	if ch == protocol.ChannelUnreliable {
		switch w.window.Observe(pkt.Header.Sequence) {
		case protocol.SeqDuplicate:
			w.stats.Duplicates++
			return nil, false, nil
		case protocol.SeqOutOfOrder:
			w.stats.OutOfOrder++
		case protocol.SeqStale:
			w.stats.Stale++
		}
		if pkt.Header.Flags.Has(protocol.FlagAckValid) {
			w.acked = w.tracker.OnAck(pkt.Header.Ack, pkt.Header.AckBits, now, w.acked[:0])
		}
	}
	if pkt.Message == nil {
		return nil, false, nil
	}
	return pkt.Message, true, nil
}

// LinkStats returns the transport counters.
func (w *Wire) LinkStats() LinkStats {
	w.mu.Lock()
	defer w.mu.Unlock()
	s := w.stats
	s.Loss = w.tracker.LossRate()
	s.RTT = w.tracker.RTT().Smoothed()
	return s
}
