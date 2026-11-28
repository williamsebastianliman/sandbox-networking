package session

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
	"github.com/williamsebastianliman/sandbox-networking/protocol/clock"
	"github.com/williamsebastianliman/sandbox-networking/protocol/transport"
)

// owner is the client or server hosting a session.
type owner interface {
	deliver(in Inbound, ch protocol.Channel) bool
	emit(ev Event)
	sendDatagram(ctx context.Context, b []byte, addr net.Addr) error
	sessionClosed(s *Session)
	udpUnbound(s *Session, addr net.Addr)
	onReliable(s *Session, p protocol.Packet) bool
	onDatagram(s *Session, p protocol.Packet) bool
}

// Stats is a snapshot of per-session counters.
type Stats struct {
	// ReliableSent counts messages sent on the reliable channel.
	ReliableSent uint64
	// ReliableReceived counts messages received on the reliable channel.
	ReliableReceived uint64
	// ReliableBytesSent counts reliable bytes sent.
	ReliableBytesSent uint64
	// ReliableBytesReceived counts reliable bytes received.
	ReliableBytesReceived uint64
	// DatagramsSent counts datagrams sent.
	DatagramsSent uint64
	// DatagramsReceived counts datagrams accepted from the bound peer.
	DatagramsReceived uint64
	// DatagramBytesSent counts datagram bytes sent.
	DatagramBytesSent uint64
	// DatagramBytesReceived counts datagram bytes received.
	DatagramBytesReceived uint64
	// Duplicates counts datagrams discarded as duplicates.
	Duplicates uint64
	// OutOfOrder counts datagrams that arrived after a newer one.
	OutOfOrder uint64
	// Stale counts datagrams older than the receive window.
	Stale uint64
	// AuthFailures counts datagrams whose AUTH_TAG failed.
	AuthFailures uint64
	// Malformed counts datagrams that failed to decode.
	Malformed uint64
	// InboundDropped counts messages dropped by inbound backpressure.
	InboundDropped uint64
	// PacketsAcked counts sent datagrams acknowledged by the peer.
	PacketsAcked uint64
	// PacketsLost counts sent datagrams declared lost.
	PacketsLost uint64
	// LossRate is the recent datagram loss fraction.
	LossRate float64
	// RTT is the smoothed round-trip time measured by reliable heartbeats.
	RTT time.Duration
	// RTTVariation is the reliable RTT mean deviation.
	RTTVariation time.Duration
	// UDPRTT is the smoothed round-trip time measured by datagram acknowledgments.
	UDPRTT time.Duration
}

type counters struct {
	relSent, relRecv, relBytesSent, relBytesRecv     atomic.Uint64
	dgSent, dgRecv, dgBytesSent, dgBytesRecv         atomic.Uint64
	dups, ooo, stale, authFail, malformed, inDropped atomic.Uint64
}

// Session is one established protocol session, on either the client or the
// server side. Its methods are safe for concurrent use.
type Session struct {
	cfg    *Config
	codec  *protocol.Codec
	clk    clock.Clock
	own    owner
	server bool
	epoch  time.Time
	sm     *protocol.StateMachine
	ctx    context.Context
	cancel context.CancelFunc
	wg     *sync.WaitGroup
	done   chan struct{}
	once   sync.Once
	stats  counters

	mu           sync.Mutex
	id           uint64
	conn         transport.Conn
	connGen      uint64
	token        protocol.Token
	udpKey       protocol.UDPKey
	nonce        protocol.Nonce
	nonceValid   bool
	lastNonce    protocol.Nonce
	udpAddr      net.Addr
	udpBound     bool
	boundCh      chan struct{}
	version      uint8
	caps         uint32
	heartbeat    time.Duration
	inactivity   time.Duration
	grace        time.Duration
	lastRecv     time.Time
	suspendedAt  time.Time
	hbID         uint64
	rtt          protocol.RTTEstimator
	closeReason  protocol.DisconnectReason
	closeMessage string

	sendMu sync.Mutex
	tcpSeq uint32

	udpMu      sync.Mutex
	sendTrack  *protocol.SendTracker
	recvWindow *protocol.ReceiveWindow
	ackScratch []protocol.AckedPacket
}

// newSession returns a session in StateIdle whose goroutines join wg and
// stop when parent is done.
func newSession(parent context.Context, cfg *Config, codec *protocol.Codec, own owner, server bool, wg *sync.WaitGroup) *Session {
	ctx, cancel := context.WithCancel(parent)
	now := cfg.Clock.Now()
	return &Session{
		cfg:        cfg,
		codec:      codec,
		clk:        cfg.Clock,
		own:        own,
		server:     server,
		epoch:      now,
		sm:         protocol.NewStateMachine(),
		ctx:        ctx,
		cancel:     cancel,
		wg:         wg,
		done:       make(chan struct{}),
		boundCh:    make(chan struct{}),
		heartbeat:  cfg.HeartbeatInterval,
		inactivity: cfg.InactivityTimeout,
		grace:      cfg.ResumeGrace,
		lastRecv:   now,
		sendTrack:  protocol.NewSendTracker(0, 0),
		recvWindow: protocol.NewReceiveWindow(cfg.ReceiveWindow),
	}
}

// ID returns the session id.
func (s *Session) ID() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.id
}

// State returns the lifecycle state.
func (s *Session) State() protocol.SessionState { return s.sm.State() }

// Version returns the negotiated protocol version.
func (s *Session) Version() uint8 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.version
}

// Capabilities returns the negotiated capability set.
func (s *Session) Capabilities() uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.caps
}

// RemoteAddr returns the remote address of the reliable connection.
func (s *Session) RemoteAddr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn == nil {
		return nil
	}
	return s.conn.RemoteAddr()
}

// UDPAddr returns the peer datagram address (bound client address on the
// server, server address on the client), or nil.
func (s *Session) UDPAddr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.udpAddr
}

// UDPBound reports whether the UDP association is established.
func (s *Session) UDPBound() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.udpBound
}

// Done returns a channel closed when the session is finally closed.
func (s *Session) Done() <-chan struct{} { return s.done }

// CloseReason returns the reason and message of the final close.
func (s *Session) CloseReason() (protocol.DisconnectReason, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeReason, s.closeMessage
}

// WaitUDPBound blocks until the UDP association is established, ctx is done
// or the session closes.
func (s *Session) WaitUDPBound(ctx context.Context) error {
	for {
		s.mu.Lock()
		bound, ch := s.udpBound, s.boundCh
		s.mu.Unlock()
		if bound {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-s.done:
			return ErrClosed
		}
	}
}

// Stats returns a snapshot of the session counters.
func (s *Session) Stats() Stats {
	st := Stats{
		ReliableSent:          s.stats.relSent.Load(),
		ReliableReceived:      s.stats.relRecv.Load(),
		ReliableBytesSent:     s.stats.relBytesSent.Load(),
		ReliableBytesReceived: s.stats.relBytesRecv.Load(),
		DatagramsSent:         s.stats.dgSent.Load(),
		DatagramsReceived:     s.stats.dgRecv.Load(),
		DatagramBytesSent:     s.stats.dgBytesSent.Load(),
		DatagramBytesReceived: s.stats.dgBytesRecv.Load(),
		Duplicates:            s.stats.dups.Load(),
		OutOfOrder:            s.stats.ooo.Load(),
		Stale:                 s.stats.stale.Load(),
		AuthFailures:          s.stats.authFail.Load(),
		Malformed:             s.stats.malformed.Load(),
		InboundDropped:        s.stats.inDropped.Load(),
	}
	s.mu.Lock()
	st.RTT = s.rtt.Smoothed()
	st.RTTVariation = s.rtt.Variation()
	s.mu.Unlock()
	s.udpMu.Lock()
	ss := s.sendTrack.Stats()
	r := s.sendTrack.RTT()
	st.PacketsAcked = ss.Acked
	st.PacketsLost = ss.Lost
	st.LossRate = s.sendTrack.LossRate()
	st.UDPRTT = r.Smoothed()
	s.udpMu.Unlock()
	return st
}

// Send sends m on the reliable channel, blocking while the transport queue
// is full until ctx is done.
func (s *Session) Send(ctx context.Context, m protocol.Message) error {
	if !s.sm.State().Usable() {
		return ErrNotConnected
	}
	return s.sendReliable(ctx, m, false)
}

// TrySend sends m on the reliable channel without blocking; it returns
// transport.ErrQueueFull when the queue is full.
func (s *Session) TrySend(m protocol.Message) error {
	if !s.sm.State().Usable() {
		return ErrNotConnected
	}
	return s.sendReliable(s.ctx, m, true)
}

// sendReliable encodes m with the next reliable sequence and queues it.
func (s *Session) sendReliable(ctx context.Context, m protocol.Message, nonBlocking bool) error {
	s.mu.Lock()
	conn, id := s.conn, s.id
	s.mu.Unlock()
	if conn == nil {
		return ErrNotConnected
	}
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	b, err := s.codec.Encode(protocol.Header{SessionID: id, Sequence: s.tcpSeq}, m, protocol.ChannelReliable, nil)
	if err != nil {
		return err
	}
	if nonBlocking {
		err = transport.TrySend(conn, b)
	} else {
		err = conn.Send(ctx, b)
	}
	if err != nil {
		return err
	}
	s.tcpSeq++
	s.stats.relSent.Add(1)
	s.stats.relBytesSent.Add(uint64(len(b)))
	return nil
}

// SendUnreliable sends m as one datagram over the bound UDP association. It
// returns ErrUDPNotBound before binding (or falls back to the reliable
// channel when Config.UnreliableFallback is set) and an error wrapping
// protocol.ErrMessageTooLarge when the encoded datagram exceeds the budget.
func (s *Session) SendUnreliable(ctx context.Context, m protocol.Message) error {
	if !s.sm.State().Usable() {
		return ErrNotConnected
	}
	if !s.UDPBound() {
		if s.cfg.UnreliableFallback {
			return s.sendReliable(ctx, m, false)
		}
		return ErrUDPNotBound
	}
	return s.sendDatagram(ctx, m)
}

// sendDatagram encodes m with the next datagram sequence and the current
// acknowledgment state and sends it to the peer UDP address.
func (s *Session) sendDatagram(ctx context.Context, m protocol.Message) error {
	s.mu.Lock()
	id, addr, key, caps := s.id, s.udpAddr, s.udpKey, s.caps
	s.mu.Unlock()
	if addr == nil {
		return ErrUDPNotBound
	}
	var authKey []byte
	if caps&protocol.CapAuthTag != 0 {
		authKey = key[:]
	}
	s.udpMu.Lock()
	defer s.udpMu.Unlock()
	h := protocol.Header{SessionID: id, Sequence: s.sendTrack.NextSequence()}
	if ack, bits, ok := s.recvWindow.Ack(); ok {
		h.Flags |= protocol.FlagAckValid
		h.Ack, h.AckBits = ack, bits
	}
	b, err := s.codec.Encode(h, m, protocol.ChannelUnreliable, authKey)
	if err != nil {
		return err
	}
	if err := s.own.sendDatagram(ctx, b, addr); err != nil {
		return err
	}
	s.sendTrack.OnSent(s.clk.Now(), len(b))
	s.stats.dgSent.Add(1)
	s.stats.dgBytesSent.Add(uint64(len(b)))
	return nil
}

// Close gracefully closes the session: it sends DISCONNECT with reason,
// drains the reliable connection and emits EventDisconnected.
func (s *Session) Close(reason protocol.DisconnectReason, message string) error {
	s.sm.Transition(protocol.StateClosing)
	s.finalize(reason, message, nil, true)
	return nil
}

// finalize terminates the session once: optionally sends DISCONNECT, closes
// the connection, cancels the session goroutines, notifies the owner and
// emits EventDisconnected.
func (s *Session) finalize(reason protocol.DisconnectReason, message string, cause error, notify bool) {
	s.once.Do(func() {
		s.sm.Close()
		s.mu.Lock()
		conn := s.conn
		s.closeReason, s.closeMessage = reason, message
		s.mu.Unlock()
		if conn != nil {
			if notify {
				s.sendMu.Lock()
				b, err := s.codec.Encode(protocol.Header{SessionID: s.ID(), Sequence: s.tcpSeq}, &protocol.Disconnect{Reason: reason, Message: message}, protocol.ChannelReliable, nil)
				if err == nil {
					transport.TrySend(conn, b)
				}
				s.sendMu.Unlock()
			}
			conn.Close()
		}
		s.cancel()
		s.own.sessionClosed(s)
		close(s.done)
		s.own.emit(Event{Kind: EventDisconnected, Session: s, Reason: reason, Message: message, Err: cause, At: s.clk.Now()})
	})
}

// touch records inbound activity.
func (s *Session) touch(now time.Time) {
	s.mu.Lock()
	s.lastRecv = now
	s.mu.Unlock()
}

// startReader starts the reliable read loop for conn of generation gen.
func (s *Session) startReader(conn transport.Conn, gen uint64) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.readLoop(conn, gen)
	}()
}

// readLoop reads reliable frames from conn until it fails or the session ends.
func (s *Session) readLoop(conn transport.Conn, gen uint64) {
	for {
		b, err := conn.Recv(s.ctx)
		if err != nil {
			s.onConnLost(gen, err)
			return
		}
		now := s.clk.Now()
		s.stats.relRecv.Add(1)
		s.stats.relBytesRecv.Add(uint64(len(b)))
		p, err := s.codec.Decode(b, protocol.ChannelReliable, nil)
		if err != nil {
			h, _ := protocol.DecodeHeader(b)
			if errors.Is(err, protocol.ErrUnknownMessageType) {
				s.sendReliable(s.ctx, &protocol.ErrorMessage{Code: protocol.ErrorUnsupportedType, RelatedType: h.Type, RelatedSequence: h.Sequence, Message: "unsupported message type"}, true)
				continue
			}
			s.sendReliable(s.ctx, &protocol.ErrorMessage{Code: protocol.ErrorMalformed, RelatedType: h.Type, RelatedSequence: h.Sequence, Message: err.Error()}, true)
			s.finalize(protocol.DisconnectProtocolError, err.Error(), err, true)
			return
		}
		if p.Message == nil {
			continue
		}
		if p.Header.SessionID != s.ID() {
			s.finalize(protocol.DisconnectProtocolError, "session id mismatch", nil, true)
			return
		}
		s.touch(now)
		if !s.handleReliable(p, now) {
			return
		}
	}
}

// handleReliable processes one reliable packet and reports whether reading continues.
func (s *Session) handleReliable(p protocol.Packet, now time.Time) bool {
	switch m := p.Message.(type) {
	case *protocol.Heartbeat:
		s.sendReliable(s.ctx, &protocol.HeartbeatAck{ID: m.ID, EchoSendTimeNs: m.SendTimeNs}, true)
		return true
	case *protocol.HeartbeatAck:
		rtt := now.Sub(s.epoch) - time.Duration(m.EchoSendTimeNs)
		s.mu.Lock()
		s.rtt.Update(rtt)
		s.mu.Unlock()
		return true
	case *protocol.Disconnect:
		s.finalize(m.Reason, m.Message, nil, false)
		return false
	case *protocol.Connect, *protocol.ConnectAccept, *protocol.ConnectReject, *protocol.UDPBind, *protocol.UDPBindAck:
		s.finalize(protocol.DisconnectProtocolError, "unexpected "+p.Header.Type.String(), nil, true)
		return false
	}
	if s.own.onReliable(s, p) {
		return true
	}
	if !s.own.deliver(Inbound{Session: s, Header: p.Header, Message: p.Message, Channel: protocol.ChannelReliable, Class: protocol.SeqNew, ReceivedAt: now}, protocol.ChannelReliable) {
		s.stats.inDropped.Add(1)
	}
	return true
}

// handleDatagram processes one datagram from the bound peer address.
func (s *Session) handleDatagram(f protocol.Frame) {
	now := s.clk.Now()
	s.mu.Lock()
	key, caps := s.udpKey, s.caps
	s.mu.Unlock()
	if caps&protocol.CapAuthTag != 0 {
		if err := f.VerifyAuth(key[:]); err != nil {
			s.stats.authFail.Add(1)
			return
		}
	}
	class := s.observe(f.Header, now)
	if class == protocol.SeqDuplicate {
		s.stats.dups.Add(1)
		return
	}
	p, err := s.codec.DecodeFrame(f)
	if err != nil || p.Message == nil {
		if err != nil {
			s.stats.malformed.Add(1)
		}
		return
	}
	s.stats.dgRecv.Add(1)
	s.stats.dgBytesRecv.Add(uint64(len(f.Raw)))
	s.touch(now)
	switch m := p.Message.(type) {
	case *protocol.Heartbeat:
		s.sendDatagram(s.ctx, &protocol.HeartbeatAck{ID: m.ID, EchoSendTimeNs: m.SendTimeNs})
		return
	case *protocol.HeartbeatAck, *protocol.UDPBind:
		return
	}
	if s.own.onDatagram(s, p) {
		return
	}
	if !s.own.deliver(Inbound{Session: s, Header: p.Header, Message: p.Message, Channel: protocol.ChannelUnreliable, Class: class, ReceivedAt: now}, protocol.ChannelUnreliable) {
		s.stats.inDropped.Add(1)
	}
}

// observe classifies a datagram sequence and processes its acknowledgment fields.
func (s *Session) observe(h protocol.Header, now time.Time) protocol.SeqClass {
	s.udpMu.Lock()
	defer s.udpMu.Unlock()
	class := s.recvWindow.Observe(h.Sequence)
	switch class {
	case protocol.SeqOutOfOrder:
		s.stats.ooo.Add(1)
	case protocol.SeqStale:
		s.stats.stale.Add(1)
	}
	if class != protocol.SeqDuplicate && h.Flags.Has(protocol.FlagAckValid) {
		s.ackScratch = s.sendTrack.OnAck(h.Ack, h.AckBits, now, s.ackScratch[:0])
	}
	return class
}

// resetUnreliable clears datagram sequencing state.
func (s *Session) resetUnreliable() {
	s.udpMu.Lock()
	s.sendTrack = protocol.NewSendTracker(0, 0)
	s.recvWindow.Reset()
	s.udpMu.Unlock()
}

// setBound marks the UDP association established or cleared.
func (s *Session) setBoundLocked(bound bool) {
	if bound == s.udpBound {
		return
	}
	s.udpBound = bound
	if bound {
		close(s.boundCh)
	} else {
		s.boundCh = make(chan struct{})
	}
}

// onConnLost handles the failure of the reliable connection of generation gen.
func (s *Session) onConnLost(gen uint64, err error) {
	s.mu.Lock()
	if gen != s.connGen {
		s.mu.Unlock()
		return
	}
	st := s.sm.State()
	if st == protocol.StateClosing || st == protocol.StateClosed {
		s.mu.Unlock()
		return
	}
	resumable := s.caps&protocol.CapResume != 0 && s.grace > 0
	if !resumable {
		s.mu.Unlock()
		s.finalize(protocol.DisconnectTransportError, "transport lost", err, false)
		return
	}
	if s.sm.Transition(protocol.StateResuming) != nil {
		s.mu.Unlock()
		return
	}
	s.suspendedAt = s.clk.Now()
	conn := s.conn
	addr := s.udpAddr
	s.setBoundLocked(false)
	if s.server {
		s.udpAddr = nil
	}
	s.mu.Unlock()
	if conn != nil {
		conn.Close()
	}
	if s.server && addr != nil {
		s.own.udpUnbound(s, addr)
	}
	s.own.emit(Event{Kind: EventSuspended, Session: s, Err: err, At: s.clk.Now()})
}

// startTicker starts the heartbeat and timeout loop.
func (s *Session) startTicker() {
	s.mu.Lock()
	interval := s.heartbeat
	s.mu.Unlock()
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		t := s.clk.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-s.ctx.Done():
				return
			case now := <-t.C():
				s.tick(now)
			}
		}
	}()
}

// tick sends heartbeats and enforces the inactivity timeout and the resume grace period.
func (s *Session) tick(now time.Time) {
	st := s.sm.State()
	s.mu.Lock()
	idle := now.Sub(s.lastRecv)
	suspended := now.Sub(s.suspendedAt)
	inactivity, grace := s.inactivity, s.grace
	bound := s.udpBound
	s.hbID++
	hb := &protocol.Heartbeat{ID: s.hbID, SendTimeNs: int64(now.Sub(s.epoch))}
	s.mu.Unlock()
	switch {
	case st == protocol.StateResuming:
		if suspended >= grace {
			s.finalize(protocol.DisconnectResumeExpired, "resume grace period elapsed", nil, false)
		}
	case st.Usable():
		if idle >= inactivity {
			s.finalize(protocol.DisconnectTimeout, "inactivity timeout", nil, true)
			return
		}
		s.sendReliable(s.ctx, hb, true)
		if bound {
			s.sendDatagram(s.ctx, hb)
			s.udpMu.Lock()
			timeout := max(4*s.sendTrack.RTT().Smoothed(), 2*time.Second)
			s.sendTrack.Expire(now, timeout)
			s.udpMu.Unlock()
		}
	}
}
