package session

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
	"github.com/williamsebastianliman/sandbox-networking/protocol/transport"
)

// ClientConfig configures a Client.
type ClientConfig struct {
	Config
	// ServerAddr is the server reliable address.
	ServerAddr string
	// PacketAddr is the local UDP address (default ":0").
	PacketAddr string
	// DisableUDP keeps the session reliable-only.
	DisableUDP bool
	// ClientName identifies the client software in CONNECT.
	ClientName string
	// AuthData is opaque application credential data sent in CONNECT.
	AuthData []byte
	// BindAttempts is the number of UDP_BIND transmissions per challenge (default 10).
	BindAttempts int
	// BindInterval is the delay between UDP_BIND retransmissions (default 250ms).
	BindInterval time.Duration
}

// Client is the client side of one session.
type Client struct {
	cfg    ClientConfig
	codec  *protocol.Codec
	s      *Session
	pc     transport.PacketConn
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	stop   chan struct{}
	once   sync.Once
	inbox  chan Inbound
	events chan Event
	kick   chan struct{}
	recon  sync.Mutex
}

// Dial connects to the server, performs the handshake and, when UDP was
// negotiated, starts the UDP association in the background. It returns a
// *RejectError when the server rejects the client.
func Dial(ctx context.Context, cfg ClientConfig) (*Client, error) {
	c, err := cfg.Config.normalize()
	if err != nil {
		return nil, err
	}
	cfg.Config = c
	if cfg.PacketAddr == "" {
		cfg.PacketAddr = ":0"
	}
	if cfg.BindAttempts <= 0 {
		cfg.BindAttempts = 10
	}
	if cfg.BindInterval <= 0 {
		cfg.BindInterval = 250 * time.Millisecond
	}
	if cfg.DisableUDP {
		cfg.Capabilities &^= protocol.CapUDP | protocol.CapAuthTag
	}
	cctx, cancel := context.WithCancel(context.Background())
	cl := &Client{
		cfg:    cfg,
		codec:  protocol.NewCodec(c.Registry, c.Limits),
		ctx:    cctx,
		cancel: cancel,
		stop:   make(chan struct{}),
		inbox:  make(chan Inbound, c.InboundQueue),
		events: make(chan Event, c.EventQueue),
		kick:   make(chan struct{}, 1),
	}
	s := newSession(cctx, &cl.cfg.Config, cl.codec, cl, false, &cl.wg)
	cl.s = s
	s.sm.Transition(protocol.StateConnecting)
	conn, err := c.Network.Dial(ctx, cfg.ServerAddr)
	if err != nil {
		cancel()
		return nil, err
	}
	s.sm.Transition(protocol.StateHandshaking)
	acc, err := cl.handshake(ctx, conn, &protocol.Connect{
		MinVersion:   protocol.MinSupportedVersion,
		MaxVersion:   protocol.MaxSupportedVersion,
		Capabilities: cfg.Capabilities,
		ClientName:   cfg.ClientName,
		AuthData:     cfg.AuthData,
	})
	if err != nil {
		conn.Close()
		cancel()
		return nil, err
	}
	cl.apply(acc, conn)
	s.sm.Transition(protocol.StateConnected)
	if acc.Capabilities&protocol.CapUDP != 0 && acc.UDPPort != 0 {
		if err := cl.openUDP(ctx, conn, acc.UDPPort); err != nil {
			cl.emit(Event{Kind: EventUDPBindFailed, Session: s, Err: err, At: c.Clock.Now()})
		}
	}
	s.startReader(conn, 0)
	s.startTicker()
	cl.emit(Event{Kind: EventConnected, Session: s, At: c.Clock.Now()})
	if cl.pc != nil {
		cl.kickBind()
	}
	return cl, nil
}

// handshake sends req on conn and waits for CONNECT_ACCEPT or CONNECT_REJECT.
func (c *Client) handshake(ctx context.Context, conn transport.Conn, req *protocol.Connect) (*protocol.ConnectAccept, error) {
	b, err := c.codec.Encode(protocol.Header{}, req, protocol.ChannelReliable, nil)
	if err != nil {
		return nil, err
	}
	if err := conn.Send(ctx, b); err != nil {
		return nil, err
	}
	hctx, cancel := withClockTimeout(ctx, c.cfg.Clock, c.cfg.HandshakeTimeout)
	defer cancel()
	rb, err := conn.Recv(hctx)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrHandshake, err)
	}
	p, err := c.codec.Decode(rb, protocol.ChannelReliable, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrHandshake, err)
	}
	switch m := p.Message.(type) {
	case *protocol.ConnectAccept:
		if m.Version < req.MinVersion || m.Version > req.MaxVersion || m.SessionID == 0 || p.Header.SessionID != m.SessionID {
			return nil, fmt.Errorf("%w: invalid CONNECT_ACCEPT", ErrHandshake)
		}
		return m, nil
	case *protocol.ConnectReject:
		return nil, &RejectError{Code: m.Code, Message: m.Message}
	}
	return nil, fmt.Errorf("%w: unexpected %s", ErrHandshake, p.Header.Type)
}

// apply installs the session parameters of acc with connection conn.
func (c *Client) apply(acc *protocol.ConnectAccept, conn transport.Conn) {
	s := c.s
	s.mu.Lock()
	defer s.mu.Unlock()
	s.id = acc.SessionID
	s.conn = conn
	s.token = acc.SessionToken
	s.udpKey = protocol.DeriveUDPKey(acc.SessionToken)
	s.nonce, s.nonceValid = acc.BindNonce, true
	s.version = acc.Version
	s.caps = acc.Capabilities & c.cfg.Capabilities
	if acc.HeartbeatIntervalMs > 0 {
		s.heartbeat = time.Duration(acc.HeartbeatIntervalMs) * time.Millisecond
	}
	if acc.InactivityTimeoutMs > 0 {
		s.inactivity = time.Duration(acc.InactivityTimeoutMs) * time.Millisecond
	}
	if acc.ResumeGraceMs > 0 {
		s.grace = time.Duration(acc.ResumeGraceMs) * time.Millisecond
	}
	s.lastRecv = c.cfg.Clock.Now()
}

// openUDP opens the local UDP endpoint, resolves the server UDP address
// from the reliable remote host and port, and starts the UDP loops.
func (c *Client) openUDP(ctx context.Context, conn transport.Conn, port uint16) error {
	host, _, err := net.SplitHostPort(conn.RemoteAddr().String())
	if err != nil {
		return err
	}
	addr, err := c.cfg.Network.ResolvePacketAddr(net.JoinHostPort(host, fmt.Sprint(port)))
	if err != nil {
		return err
	}
	pc, err := c.cfg.Network.ListenPacket(ctx, c.cfg.PacketAddr)
	if err != nil {
		return err
	}
	c.pc = pc
	c.s.mu.Lock()
	c.s.udpAddr = addr
	c.s.mu.Unlock()
	c.wg.Add(2)
	go c.packetLoop()
	go c.bindLoop()
	return nil
}

// kickBind schedules a UDP bind round with the current nonce.
func (c *Client) kickBind() {
	select {
	case c.kick <- struct{}{}:
	default:
	}
}

// packetLoop receives datagrams from the server UDP address.
func (c *Client) packetLoop() {
	defer c.wg.Done()
	s := c.s
	for {
		b, addr, err := c.pc.RecvFrom(s.ctx)
		if err != nil {
			if s.ctx.Err() != nil || errors.Is(err, transport.ErrClosed) {
				return
			}
			continue
		}
		s.mu.Lock()
		srv, id := s.udpAddr, s.id
		s.mu.Unlock()
		if srv == nil || addr.String() != srv.String() {
			continue
		}
		f, err := protocol.ParseFrame(b, c.cfg.Limits, protocol.ChannelUnreliable)
		if err != nil {
			s.stats.malformed.Add(1)
			continue
		}
		if f.Header.SessionID != id {
			continue
		}
		s.handleDatagram(f)
	}
}

// bindLoop runs UDP bind rounds: each round transmits UDP_BIND up to
// BindAttempts times until UDP_BIND_ACK arrives.
func (c *Client) bindLoop() {
	defer c.wg.Done()
	s := c.s
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-c.kick:
		}
		bound, restart := false, false
		for attempt := 0; attempt < c.cfg.BindAttempts && !bound; attempt++ {
			s.mu.Lock()
			bound = s.udpBound
			id, key, nonce, valid, ch := s.id, s.udpKey, s.nonce, s.nonceValid, s.boundCh
			s.mu.Unlock()
			if bound || !valid {
				break
			}
			if st := s.sm.State(); st == protocol.StateConnected || st == protocol.StateActive {
				s.sm.Transition(protocol.StateBindingUDP)
			}
			s.sendDatagram(s.ctx, &protocol.UDPBind{SessionID: id, Nonce: nonce, Proof: protocol.BindProof(key, id, nonce)})
			t := c.cfg.Clock.NewTimer(c.cfg.BindInterval)
			select {
			case <-ch:
				bound = true
			case <-t.C():
			case <-c.kick:
				restart = true
			case <-s.ctx.Done():
				t.Stop()
				return
			}
			t.Stop()
			if restart {
				break
			}
		}
		if restart {
			c.kickBind()
			continue
		}
		if !bound && !s.UDPBound() {
			if s.sm.State() == protocol.StateBindingUDP {
				s.sm.Transition(protocol.StateConnected)
			}
			c.emit(Event{Kind: EventUDPBindFailed, Session: s, Err: errors.New("session: udp bind attempts exhausted"), At: c.cfg.Clock.Now()})
		}
	}
}

// Session returns the underlying session.
func (c *Client) Session() *Session { return c.s }

// ID returns the session id.
func (c *Client) ID() uint64 { return c.s.ID() }

// Inbox returns the inbound message channel (unused when Config.Handler is set).
func (c *Client) Inbox() <-chan Inbound { return c.inbox }

// Events returns the event channel (unused when Config.EventHandler is set).
// The application must drain it; delivery blocks while it is full.
func (c *Client) Events() <-chan Event { return c.events }

// Send sends m on the reliable channel.
func (c *Client) Send(ctx context.Context, m protocol.Message) error { return c.s.Send(ctx, m) }

// TrySend sends m on the reliable channel without blocking.
func (c *Client) TrySend(m protocol.Message) error { return c.s.TrySend(m) }

// SendUnreliable sends m as a datagram; see Session.SendUnreliable.
func (c *Client) SendUnreliable(ctx context.Context, m protocol.Message) error {
	return c.s.SendUnreliable(ctx, m)
}

// Stats returns session counters.
func (c *Client) Stats() Stats { return c.s.Stats() }

// WaitUDPBound blocks until the UDP association exists, ctx is done or the session closes.
func (c *Client) WaitUDPBound(ctx context.Context) error { return c.s.WaitUDPBound(ctx) }

// LocalPacketAddr returns the local UDP address, or nil.
func (c *Client) LocalPacketAddr() net.Addr {
	if c.pc == nil {
		return nil
	}
	return c.pc.LocalAddr()
}

// RequestBindChallenge asks the server for a fresh bind nonce; the client
// rebinds automatically when it arrives. Use it after a local address change.
func (c *Client) RequestBindChallenge(ctx context.Context) error {
	if c.pc == nil {
		return ErrUDPNotBound
	}
	return c.s.Send(ctx, &protocol.UDPBindChallenge{})
}

// Reconnect resumes a suspended session over a new reliable connection
// using the stored session id and token. The server issues a new token and
// bind nonce, unreliable sequencing restarts, and EventResumed is emitted.
// A *RejectError from the server closes the session; other errors leave it
// suspended so Reconnect can be retried within the grace period.
func (c *Client) Reconnect(ctx context.Context) error {
	c.recon.Lock()
	defer c.recon.Unlock()
	s := c.s
	if s.sm.State() != protocol.StateResuming {
		return ErrNotResumable
	}
	conn, err := c.cfg.Network.Dial(ctx, c.cfg.ServerAddr)
	if err != nil {
		return err
	}
	s.mu.Lock()
	id, token := s.id, s.token
	s.mu.Unlock()
	acc, err := c.handshake(ctx, conn, &protocol.Connect{
		MinVersion:        protocol.MinSupportedVersion,
		MaxVersion:        protocol.MaxSupportedVersion,
		Capabilities:      c.cfg.Capabilities,
		ClientName:        c.cfg.ClientName,
		AuthData:          c.cfg.AuthData,
		Resume:            true,
		PreviousSessionID: id,
		ResumeToken:       token,
	})
	if err != nil {
		conn.Close()
		var re *RejectError
		if errors.As(err, &re) {
			s.finalize(protocol.DisconnectResumeExpired, re.Message, err, false)
		}
		return err
	}
	if !acc.Resumed || acc.SessionID != id {
		conn.Close()
		return fmt.Errorf("%w: server did not resume session", ErrHandshake)
	}
	s.mu.Lock()
	s.conn = conn
	s.connGen++
	gen := s.connGen
	s.token = acc.SessionToken
	s.udpKey = protocol.DeriveUDPKey(acc.SessionToken)
	s.nonce, s.nonceValid = acc.BindNonce, true
	s.setBoundLocked(false)
	s.lastRecv = c.cfg.Clock.Now()
	s.mu.Unlock()
	s.resetUnreliable()
	s.sendMu.Lock()
	s.tcpSeq = 0
	s.sendMu.Unlock()
	if err := s.sm.Transition(protocol.StateConnected); err != nil {
		conn.Close()
		return err
	}
	s.startReader(conn, gen)
	c.emit(Event{Kind: EventResumed, Session: s, At: c.cfg.Clock.Now()})
	if c.pc != nil {
		c.kickBind()
	}
	return nil
}

// Close sends DISCONNECT, closes all transports and waits for the client
// goroutines to exit.
func (c *Client) Close() error {
	c.once.Do(func() {
		c.s.Close(protocol.DisconnectNormal, "client closed")
		close(c.stop)
		c.cancel()
		if c.pc != nil {
			c.pc.Close()
		}
	})
	c.wg.Wait()
	return nil
}

// deliver hands an inbound message to the application.
func (c *Client) deliver(in Inbound, ch protocol.Channel) bool {
	if c.cfg.Handler != nil {
		c.cfg.Handler(in)
		return true
	}
	if ch == protocol.ChannelUnreliable || c.cfg.InboundPolicy == InboundDrop {
		select {
		case c.inbox <- in:
			return true
		default:
			return false
		}
	}
	select {
	case c.inbox <- in:
		return true
	case <-c.ctx.Done():
		return false
	case <-c.stop:
		return false
	}
}

// emit hands an event to the application.
func (c *Client) emit(ev Event) {
	if c.cfg.EventHandler != nil {
		c.cfg.EventHandler(ev)
		return
	}
	select {
	case c.events <- ev:
		return
	default:
	}
	select {
	case c.events <- ev:
	case <-c.ctx.Done():
	case <-c.stop:
	}
}

// sendDatagram writes b to addr on the client UDP endpoint.
func (c *Client) sendDatagram(ctx context.Context, b []byte, addr net.Addr) error {
	if c.pc == nil {
		return ErrUDPNotBound
	}
	return c.pc.SendTo(ctx, b, addr)
}

// sessionClosed releases the UDP endpoint after the session ends.
func (c *Client) sessionClosed(*Session) {
	if c.pc != nil {
		c.pc.Close()
	}
}

// udpUnbound is a no-op on the client.
func (c *Client) udpUnbound(*Session, net.Addr) {}

// onReliable handles client-side session control messages.
func (c *Client) onReliable(s *Session, p protocol.Packet) bool {
	if m, ok := p.Message.(*protocol.UDPBindChallenge); ok {
		if !m.Nonce.IsZero() && c.pc != nil {
			s.mu.Lock()
			s.nonce, s.nonceValid = m.Nonce, true
			s.setBoundLocked(false)
			s.mu.Unlock()
			c.kickBind()
		}
		return true
	}
	return false
}

// onDatagram handles client-side session control datagrams.
func (c *Client) onDatagram(s *Session, p protocol.Packet) bool {
	m, ok := p.Message.(*protocol.UDPBindAck)
	if !ok {
		return false
	}
	s.mu.Lock()
	fresh := !s.udpBound && s.nonceValid && m.Nonce == s.nonce
	if fresh {
		s.nonceValid = false
		s.setBoundLocked(true)
	}
	s.mu.Unlock()
	if fresh {
		if st := s.sm.State(); st == protocol.StateBindingUDP || st == protocol.StateConnected {
			s.sm.Transition(protocol.StateActive)
		}
		c.emit(Event{Kind: EventUDPBound, Session: s, At: c.cfg.Clock.Now()})
	}
	return true
}
