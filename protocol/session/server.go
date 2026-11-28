package session

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"

	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
	"github.com/williamsebastianliman/sandbox-networking/protocol/transport"
)

// ServerConfig configures a Server.
type ServerConfig struct {
	Config
	// ListenAddr is the reliable listen address, for example "127.0.0.1:7000".
	ListenAddr string
	// PacketAddr is the UDP listen address; empty disables UDP.
	PacketAddr string
	// Authenticate, when set, validates a new (non-resume) CONNECT. Returning
	// a *RejectError selects the rejection code; any other error rejects with
	// RejectAuthFailed.
	Authenticate func(ctx context.Context, c *protocol.Connect, remote net.Addr) error
	// MaxSessions bounds concurrent sessions (0 is unlimited).
	MaxSessions int
}

// ServerStats counts server-wide events.
type ServerStats struct {
	// Sessions is the number of sessions in the table.
	Sessions int
	// Accepted counts accepted handshakes, resumptions excluded.
	Accepted uint64
	// Rejected counts rejected handshakes.
	Rejected uint64
	// Resumed counts successful resumptions.
	Resumed uint64
	// UnboundDrops counts datagrams from addresses without a binding or with a mismatching session id.
	UnboundDrops uint64
	// BindFailures counts UDP_BIND datagrams that failed verification.
	BindFailures uint64
	// MalformedDatagrams counts datagrams that failed header or frame validation.
	MalformedDatagrams uint64
}

// Server accepts sessions on a reliable listener and an optional UDP
// endpoint.
type Server struct {
	cfg    ServerConfig
	codec  *protocol.Codec
	ln     transport.Listener
	pc     transport.PacketConn
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	stop   chan struct{}
	once   sync.Once
	inbox  chan Inbound
	events chan Event

	mu       sync.Mutex
	sessions map[uint64]*Session
	byAddr   map[string]*Session
	conns    map[transport.Conn]struct{}

	accepted, rejected, resumed, unbound, bindFail, malformed atomic.Uint64
}

// Listen starts a server: it opens the reliable listener and, when
// configured, the UDP endpoint, and starts the accept and datagram loops.
func Listen(ctx context.Context, cfg ServerConfig) (*Server, error) {
	c, err := cfg.Config.normalize()
	if err != nil {
		return nil, err
	}
	cfg.Config = c
	ln, err := c.Network.Listen(ctx, cfg.ListenAddr)
	if err != nil {
		return nil, err
	}
	var pc transport.PacketConn
	if cfg.PacketAddr != "" {
		pc, err = c.Network.ListenPacket(ctx, cfg.PacketAddr)
		if err != nil {
			ln.Close()
			return nil, err
		}
	} else {
		cfg.Capabilities &^= protocol.CapUDP | protocol.CapAuthTag
	}
	sctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		cfg:      cfg,
		codec:    protocol.NewCodec(c.Registry, c.Limits),
		ln:       ln,
		pc:       pc,
		ctx:      sctx,
		cancel:   cancel,
		stop:     make(chan struct{}),
		inbox:    make(chan Inbound, c.InboundQueue),
		events:   make(chan Event, c.EventQueue),
		sessions: make(map[uint64]*Session),
		byAddr:   make(map[string]*Session),
		conns:    make(map[transport.Conn]struct{}),
	}
	s.wg.Add(1)
	go s.acceptLoop()
	if pc != nil {
		s.wg.Add(1)
		go s.packetLoop()
	}
	return s, nil
}

// Addr returns the reliable listen address.
func (s *Server) Addr() net.Addr { return s.ln.Addr() }

// PacketAddr returns the UDP address, or nil when UDP is disabled.
func (s *Server) PacketAddr() net.Addr {
	if s.pc == nil {
		return nil
	}
	return s.pc.LocalAddr()
}

// Inbox returns the inbound message channel (unused when Config.Handler is set).
func (s *Server) Inbox() <-chan Inbound { return s.inbox }

// Events returns the event channel (unused when Config.EventHandler is set).
// The application must drain it; delivery blocks while it is full.
func (s *Server) Events() <-chan Event { return s.events }

// Session returns the session with id.
func (s *Server) Session(id uint64) (*Session, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ss, ok := s.sessions[id]
	return ss, ok
}

// Sessions returns all sessions in the table.
func (s *Server) Sessions() []*Session {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*Session, 0, len(s.sessions))
	for _, ss := range s.sessions {
		out = append(out, ss)
	}
	return out
}

// Stats returns server-wide counters.
func (s *Server) Stats() ServerStats {
	s.mu.Lock()
	n := len(s.sessions)
	s.mu.Unlock()
	return ServerStats{
		Sessions:           n,
		Accepted:           s.accepted.Load(),
		Rejected:           s.rejected.Load(),
		Resumed:            s.resumed.Load(),
		UnboundDrops:       s.unbound.Load(),
		BindFailures:       s.bindFail.Load(),
		MalformedDatagrams: s.malformed.Load(),
	}
}

// Close shuts the server down gracefully: it stops accepting, sends
// DISCONNECT(server shutdown) to every session, closes all transports and
// waits for every goroutine to exit or ctx to be done.
func (s *Server) Close(ctx context.Context) error {
	s.once.Do(func() {
		close(s.stop)
		s.ln.Close()
		var closing sync.WaitGroup
		for _, ss := range s.Sessions() {
			closing.Add(1)
			go func(ss *Session) {
				defer closing.Done()
				ss.Close(protocol.DisconnectServerShutdown, "server shutting down")
			}(ss)
		}
		closing.Wait()
		s.cancel()
		if s.pc != nil {
			s.pc.Close()
		}
		s.mu.Lock()
		for c := range s.conns {
			c.Close()
		}
		s.mu.Unlock()
	})
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// acceptLoop accepts reliable connections and starts a handshake for each.
func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		c, err := s.ln.Accept(s.ctx)
		if err != nil {
			return
		}
		s.mu.Lock()
		s.conns[c] = struct{}{}
		s.mu.Unlock()
		s.wg.Add(1)
		go s.handleConn(c)
	}
}

// forget removes a handshaking connection from the tracking set.
func (s *Server) forget(c transport.Conn) {
	s.mu.Lock()
	delete(s.conns, c)
	s.mu.Unlock()
}

// reject sends CONNECT_REJECT and closes c.
func (s *Server) reject(c transport.Conn, code protocol.RejectCode, msg string) {
	s.rejected.Add(1)
	b, err := s.codec.Encode(protocol.Header{}, &protocol.ConnectReject{Code: code, MinVersion: protocol.MinSupportedVersion, MaxVersion: protocol.MaxSupportedVersion, Message: msg}, protocol.ChannelReliable, nil)
	if err == nil {
		transport.TrySend(c, b)
	}
	c.Close()
	s.forget(c)
}

// handleConn runs the server side of the handshake on c and then serves
// the session's reliable reader.
func (s *Server) handleConn(c transport.Conn) {
	defer s.wg.Done()
	hctx, cancel := withClockTimeout(s.ctx, s.cfg.Clock, s.cfg.HandshakeTimeout)
	b, err := c.Recv(hctx)
	cancel()
	if err != nil {
		c.Close()
		s.forget(c)
		return
	}
	p, err := s.codec.Decode(b, protocol.ChannelReliable, nil)
	if err != nil {
		s.reject(c, protocol.RejectBadRequest, err.Error())
		return
	}
	req, ok := p.Message.(*protocol.Connect)
	if !ok {
		s.reject(c, protocol.RejectBadRequest, "expected CONNECT")
		return
	}
	version, ok := protocol.NegotiateVersion(req.MinVersion, req.MaxVersion, protocol.MinSupportedVersion, protocol.MaxSupportedVersion)
	if !ok {
		s.reject(c, protocol.RejectUnsupportedVersion, "no common protocol version")
		return
	}
	select {
	case <-s.stop:
		s.reject(c, protocol.RejectShuttingDown, "server shutting down")
		return
	default:
	}
	if req.Resume {
		s.resume(c, req, version)
		return
	}
	if s.cfg.Authenticate != nil {
		if err := s.cfg.Authenticate(s.ctx, req, c.RemoteAddr()); err != nil {
			var re *RejectError
			if errors.As(err, &re) {
				s.reject(c, re.Code, re.Message)
			} else {
				s.reject(c, protocol.RejectAuthFailed, err.Error())
			}
			return
		}
	}
	ss, err := s.newSession(c, req, version)
	if err != nil {
		var re *RejectError
		if errors.As(err, &re) {
			s.reject(c, re.Code, re.Message)
		} else {
			s.reject(c, protocol.RejectUnspecified, err.Error())
		}
		return
	}
	s.forget(c)
	s.accepted.Add(1)
	s.emit(Event{Kind: EventConnected, Session: ss, At: s.cfg.Clock.Now()})
	ss.startTicker()
	ss.readLoop(c, 0)
}

// newSession creates, registers and accepts a new session on c.
func (s *Server) newSession(c transport.Conn, req *protocol.Connect, version uint8) (*Session, error) {
	token, err := protocol.NewToken()
	if err != nil {
		return nil, err
	}
	nonce, err := protocol.NewNonce()
	if err != nil {
		return nil, err
	}
	ss := newSession(s.ctx, &s.cfg.Config, s.codec, s, true, &s.wg)
	ss.sm.Transition(protocol.StateConnecting)
	ss.sm.Transition(protocol.StateHandshaking)
	s.mu.Lock()
	if s.cfg.MaxSessions > 0 && len(s.sessions) >= s.cfg.MaxSessions {
		s.mu.Unlock()
		return nil, &RejectError{Code: protocol.RejectServerFull, Message: "server full"}
	}
	var id uint64
	for {
		id, err = protocol.NewSessionID()
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		if _, dup := s.sessions[id]; !dup {
			break
		}
	}
	s.sessions[id] = ss
	s.mu.Unlock()
	ss.mu.Lock()
	ss.id = id
	ss.conn = c
	ss.token = token
	ss.udpKey = protocol.DeriveUDPKey(token)
	ss.nonce, ss.nonceValid = nonce, true
	ss.version = version
	ss.caps = req.Capabilities & s.cfg.Capabilities
	ss.mu.Unlock()
	if err := ss.sendReliable(s.ctx, s.acceptMessage(ss, false), false); err != nil {
		s.mu.Lock()
		delete(s.sessions, id)
		s.mu.Unlock()
		return nil, err
	}
	ss.sm.Transition(protocol.StateConnected)
	return ss, nil
}

// acceptMessage builds CONNECT_ACCEPT for ss.
func (s *Server) acceptMessage(ss *Session, resumed bool) *protocol.ConnectAccept {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	m := &protocol.ConnectAccept{
		Version:             ss.version,
		Capabilities:        ss.caps,
		SessionID:           ss.id,
		SessionToken:        ss.token,
		BindNonce:           ss.nonce,
		HeartbeatIntervalMs: ms(s.cfg.HeartbeatInterval),
		InactivityTimeoutMs: ms(s.cfg.InactivityTimeout),
		ResumeGraceMs:       ms(s.cfg.ResumeGrace),
		MaxMessageSize:      uint32(s.cfg.Limits.MaxMessageSize),
		MaxDatagramSize:     uint32(s.cfg.Limits.MaxDatagramSize),
		Resumed:             resumed,
	}
	if s.pc != nil && ss.caps&protocol.CapUDP != 0 {
		if port, err := addrPort(s.pc.LocalAddr()); err == nil {
			m.UDPPort = port
		}
	}
	return m
}

// resume reattaches c to the session named in req after verifying its token.
func (s *Server) resume(c transport.Conn, req *protocol.Connect, version uint8) {
	s.mu.Lock()
	ss := s.sessions[req.PreviousSessionID]
	s.mu.Unlock()
	if ss == nil {
		s.reject(c, protocol.RejectInvalidResume, "unknown session")
		return
	}
	token, err := protocol.NewToken()
	if err != nil {
		s.reject(c, protocol.RejectUnspecified, err.Error())
		return
	}
	nonce, err := protocol.NewNonce()
	if err != nil {
		s.reject(c, protocol.RejectUnspecified, err.Error())
		return
	}
	ss.mu.Lock()
	if !protocol.EqualTokens(ss.token, req.ResumeToken) || ss.caps&protocol.CapResume == 0 || ss.version != version {
		ss.mu.Unlock()
		s.reject(c, protocol.RejectInvalidResume, "invalid resume credentials")
		return
	}
	st := ss.sm.State()
	if st != protocol.StateResuming {
		if !st.Usable() || ss.sm.Transition(protocol.StateResuming) != nil {
			ss.mu.Unlock()
			s.reject(c, protocol.RejectInvalidResume, "session not resumable")
			return
		}
	}
	old, oldAddr := ss.conn, ss.udpAddr
	ss.conn = c
	ss.connGen++
	gen := ss.connGen
	ss.token = token
	ss.udpKey = protocol.DeriveUDPKey(token)
	ss.nonce, ss.nonceValid = nonce, true
	ss.lastNonce = protocol.Nonce{}
	ss.udpAddr = nil
	ss.setBoundLocked(false)
	ss.lastRecv = s.cfg.Clock.Now()
	ss.mu.Unlock()
	if old != nil {
		old.Close()
	}
	if oldAddr != nil {
		s.udpUnbound(ss, oldAddr)
	}
	ss.resetUnreliable()
	ss.sendMu.Lock()
	ss.tcpSeq = 0
	ss.sendMu.Unlock()
	if err := ss.sendReliable(s.ctx, s.acceptMessage(ss, true), false); err != nil {
		c.Close()
		s.forget(c)
		return
	}
	if ss.sm.Transition(protocol.StateConnected) != nil {
		c.Close()
		s.forget(c)
		return
	}
	s.forget(c)
	s.resumed.Add(1)
	s.emit(Event{Kind: EventResumed, Session: ss, At: s.cfg.Clock.Now()})
	ss.readLoop(c, gen)
}

// packetLoop receives datagrams, handles UDP_BIND and routes everything
// else to the session bound to the source address.
func (s *Server) packetLoop() {
	defer s.wg.Done()
	for {
		b, addr, err := s.pc.RecvFrom(s.ctx)
		if err != nil {
			if s.ctx.Err() != nil || errors.Is(err, transport.ErrClosed) {
				return
			}
			continue
		}
		f, err := protocol.ParseFrame(b, s.cfg.Limits, protocol.ChannelUnreliable)
		if err != nil {
			s.malformed.Add(1)
			continue
		}
		if f.Header.Type == protocol.MsgUDPBind {
			s.handleBind(f, addr)
			continue
		}
		s.mu.Lock()
		ss := s.byAddr[addr.String()]
		s.mu.Unlock()
		if ss == nil || ss.ID() != f.Header.SessionID {
			s.unbound.Add(1)
			continue
		}
		ss.handleDatagram(f)
	}
}

// handleBind verifies a UDP_BIND and associates its source address with the session.
func (s *Server) handleBind(f protocol.Frame, addr net.Addr) {
	s.mu.Lock()
	ss := s.sessions[f.Header.SessionID]
	s.mu.Unlock()
	if ss == nil {
		s.bindFail.Add(1)
		return
	}
	ss.mu.Lock()
	key, caps, id := ss.udpKey, ss.caps, ss.id
	ss.mu.Unlock()
	if caps&protocol.CapUDP == 0 {
		s.bindFail.Add(1)
		return
	}
	if caps&protocol.CapAuthTag != 0 && f.VerifyAuth(key[:]) != nil {
		s.bindFail.Add(1)
		return
	}
	p, err := s.codec.DecodeFrame(f)
	if err != nil {
		s.bindFail.Add(1)
		return
	}
	m, ok := p.Message.(*protocol.UDPBind)
	if !ok || m.SessionID != id || !protocol.VerifyBindProof(key, id, m.Nonce, m.Proof) {
		s.bindFail.Add(1)
		return
	}
	ss.mu.Lock()
	fresh := ss.nonceValid && m.Nonce == ss.nonce
	repeat := !fresh && !ss.lastNonce.IsZero() && m.Nonce == ss.lastNonce && ss.udpAddr != nil && ss.udpAddr.String() == addr.String()
	if !fresh && !repeat {
		ss.mu.Unlock()
		s.bindFail.Add(1)
		return
	}
	var old net.Addr
	if fresh {
		old = ss.udpAddr
		ss.nonceValid = false
		ss.lastNonce = m.Nonce
		ss.udpAddr = addr
		ss.setBoundLocked(true)
	}
	ss.mu.Unlock()
	if fresh {
		s.mu.Lock()
		if old != nil && s.byAddr[old.String()] == ss {
			delete(s.byAddr, old.String())
		}
		if prev := s.byAddr[addr.String()]; prev != nil && prev != ss {
			prev.mu.Lock()
			prev.udpAddr = nil
			prev.setBoundLocked(false)
			prev.mu.Unlock()
		}
		s.byAddr[addr.String()] = ss
		s.mu.Unlock()
	}
	ss.observe(f.Header, s.cfg.Clock.Now())
	ss.touch(s.cfg.Clock.Now())
	ss.sendDatagram(s.ctx, &protocol.UDPBindAck{SessionID: id, Nonce: m.Nonce})
	if fresh {
		if ss.sm.State() != protocol.StateActive {
			ss.sm.Transition(protocol.StateActive)
		}
		s.emit(Event{Kind: EventUDPBound, Session: ss, At: s.cfg.Clock.Now()})
	}
}

// deliver hands an inbound message to the application.
func (s *Server) deliver(in Inbound, ch protocol.Channel) bool {
	if s.cfg.Handler != nil {
		s.cfg.Handler(in)
		return true
	}
	if ch == protocol.ChannelUnreliable || s.cfg.InboundPolicy == InboundDrop {
		select {
		case s.inbox <- in:
			return true
		default:
			return false
		}
	}
	select {
	case s.inbox <- in:
		return true
	case <-s.ctx.Done():
		return false
	case <-s.stop:
		return false
	}
}

// emit hands an event to the application.
func (s *Server) emit(ev Event) {
	if s.cfg.EventHandler != nil {
		s.cfg.EventHandler(ev)
		return
	}
	select {
	case s.events <- ev:
		return
	default:
	}
	select {
	case s.events <- ev:
	case <-s.ctx.Done():
	case <-s.stop:
	}
}

// sendDatagram writes b to addr on the server UDP endpoint.
func (s *Server) sendDatagram(ctx context.Context, b []byte, addr net.Addr) error {
	if s.pc == nil {
		return ErrUDPNotBound
	}
	return s.pc.SendTo(ctx, b, addr)
}

// sessionClosed removes ss from the session and address tables.
func (s *Server) sessionClosed(ss *Session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sessions[ss.id] == ss {
		delete(s.sessions, ss.id)
	}
	for k, v := range s.byAddr {
		if v == ss {
			delete(s.byAddr, k)
		}
	}
}

// udpUnbound removes the address binding of ss.
func (s *Server) udpUnbound(ss *Session, addr net.Addr) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.byAddr[addr.String()] == ss {
		delete(s.byAddr, addr.String())
	}
}

// onReliable handles server-side session control messages.
func (s *Server) onReliable(ss *Session, p protocol.Packet) bool {
	if _, ok := p.Message.(*protocol.UDPBindChallenge); ok {
		nonce, err := protocol.NewNonce()
		if err != nil {
			return true
		}
		ss.mu.Lock()
		ss.nonce, ss.nonceValid = nonce, true
		ss.mu.Unlock()
		ss.sendReliable(s.ctx, &protocol.UDPBindChallenge{Nonce: nonce}, false)
		return true
	}
	return false
}

// onDatagram handles server-side session control datagrams.
func (s *Server) onDatagram(ss *Session, p protocol.Packet) bool {
	_, ok := p.Message.(*protocol.UDPBindAck)
	return ok
}
