package netcode

import (
	"context"
	"errors"
	"net"
	"sync"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
	"github.com/williamsebastianliman/sandbox-networking/protocol/session"
	"github.com/williamsebastianliman/sandbox-networking/protocol/transport"
)

// sessionLink adapts a protocol session to Link.
type sessionLink struct{ s *session.Session }

// Send transmits m over the session without blocking: reliable messages
// and unreliable messages sent before the UDP endpoint is bound use the
// non-blocking reliable queue, which reports a full queue as an error.
func (l sessionLink) Send(m protocol.Message, ch protocol.Channel) error {
	if ch == protocol.ChannelReliable || !l.s.UDPBound() {
		return l.s.TrySend(m)
	}
	return l.s.SendUnreliable(context.Background(), m)
}

// LinkStats returns the session transport counters.
func (l sessionLink) LinkStats() LinkStats {
	st := l.s.Stats()
	return LinkStats{
		PacketsSent:     st.ReliableSent + st.DatagramsSent,
		PacketsReceived: st.ReliableReceived + st.DatagramsReceived,
		BytesSent:       st.ReliableBytesSent + st.DatagramBytesSent,
		BytesReceived:   st.ReliableBytesReceived + st.DatagramBytesReceived,
		Duplicates:      st.Duplicates,
		OutOfOrder:      st.OutOfOrder,
		Stale:           st.Stale,
		Malformed:       st.Malformed,
		Loss:            st.LossRate,
		RTT:             st.UDPRTT,
	}
}

// Listener is a running networked server.
type Listener struct {
	stop   func()
	sess   *session.Server
	cancel context.CancelFunc
	wg     sync.WaitGroup
	errMu  sync.Mutex
	err    error
}

// Addr returns the TCP listen address.
func (l *Listener) Addr() net.Addr { return l.sess.Addr() }

// PacketAddr returns the UDP address.
func (l *Listener) PacketAddr() net.Addr { return l.sess.PacketAddr() }

// Sessions returns the session server for advanced inspection.
func (l *Listener) Sessions() *session.Server { return l.sess }

// Close stops the simulation loop and gracefully closes every session,
// waiting at most until ctx is done. It returns the first error observed.
func (l *Listener) Close(ctx context.Context) error {
	l.cancel()
	if l.stop != nil {
		l.stop()
	}
	err := l.sess.Close(ctx)
	l.wg.Wait()
	l.errMu.Lock()
	defer l.errMu.Unlock()
	if l.err != nil {
		return l.err
	}
	return err
}

// Listen starts accepting TCP and UDP sessions configured by cfg (real
// sockets unless cfg.Network is set), attaches every session as a player
// identified by its session id, and runs the simulation in real time until
// the returned Listener is closed or ctx is cancelled. The server's clock is
// used unless cfg.Clock is set. A server can be listened on once; closing
// the Listener stops it. It returns the running listener.
func (s *Server[S, I]) Listen(ctx context.Context, cfg session.ServerConfig) (*Listener, error) {
	if cfg.Clock == nil {
		cfg.Clock = s.clk
	}
	if cfg.Network == nil {
		cfg.Network = transport.NewSocketNetwork(transport.TCPConfig{}, transport.UDPConfig{})
	}
	if cfg.Limits == (protocol.Limits{}) {
		cfg.Limits = s.cfg.Limits
	}
	cfg.UnreliableFallback = true
	ctx, cancel := context.WithCancel(ctx)
	sess, err := session.Listen(ctx, cfg)
	if err != nil {
		cancel()
		return nil, err
	}
	l := &Listener{sess: sess, cancel: cancel, stop: s.Stop}
	l.wg.Add(2)
	go func() {
		defer l.wg.Done()
		attached := map[sim.PlayerID]bool{}
		attach := func(ss *session.Session) {
			id := sim.PlayerID(ss.ID())
			if s.AttachContext(ctx, id, sessionLink{s: ss}) == nil {
				attached[id] = true
			}
		}
		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-sess.Events():
				if !ok {
					return
				}
				id := sim.PlayerID(ev.Session.ID())
				switch ev.Kind {
				case session.EventConnected:
					if !attached[id] {
						attach(ev.Session)
					}
				case session.EventResumed:
					attach(ev.Session)
				case session.EventSuspended, session.EventDisconnected:
					if attached[id] {
						delete(attached, id)
						_ = s.DetachContext(ctx, id)
					}
				}
			case in, ok := <-sess.Inbox():
				if !ok {
					return
				}
				if !attached[sim.PlayerID(in.Session.ID())] {
					attach(in.Session)
				}
				if err := s.Deliver(sim.PlayerID(in.Session.ID()), in.Message, in.Channel); errors.Is(err, ErrDropped) && in.Channel == protocol.ChannelReliable {
					_ = in.Session.Close(protocol.DisconnectKicked, "server inbox overflow")
				}
			}
		}
	}()
	go func() {
		defer l.wg.Done()
		if err := s.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			l.errMu.Lock()
			l.err = err
			l.errMu.Unlock()
		}
	}()
	return l, nil
}

// Connection is a client's live network session.
type Connection struct {
	sess   *session.Client
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// Session returns the underlying protocol client for advanced use.
func (c *Connection) Session() *session.Client { return c.sess }

// Close gracefully disconnects and waits for the receive goroutines.
func (c *Connection) Close() error {
	err := c.sess.Close()
	c.cancel()
	c.wg.Wait()
	return err
}

// Dial connects to a server configured by cfg, performs the protocol
// handshake and attaches the session. The client's clock is used unless
// cfg.Clock is set. It returns the live connection.
func (c *Client[S, I]) Dial(ctx context.Context, cfg session.ClientConfig) (*Connection, error) {
	if cfg.Clock == nil {
		cfg.Clock = c.clk
	}
	if cfg.Network == nil {
		cfg.Network = transport.NewSocketNetwork(transport.TCPConfig{}, transport.UDPConfig{})
	}
	if cfg.Limits == (protocol.Limits{}) {
		cfg.Limits = c.cfg.Limits
	}
	cfg.UnreliableFallback = true
	sc, err := session.Dial(ctx, cfg)
	if err != nil {
		return nil, err
	}
	rctx, cancel := context.WithCancel(context.Background())
	conn := &Connection{sess: sc, cancel: cancel}
	c.Attach(sessionLink{s: sc.Session()})
	conn.wg.Add(2)
	go func() {
		defer conn.wg.Done()
		for {
			select {
			case <-rctx.Done():
				return
			case in, ok := <-sc.Inbox():
				if !ok {
					return
				}
				_ = c.Deliver(in.Message, in.Channel)
			}
		}
	}()
	go func() {
		defer conn.wg.Done()
		for {
			select {
			case <-rctx.Done():
				return
			case ev, ok := <-sc.Events():
				if !ok {
					return
				}
				switch ev.Kind {
				case session.EventResumed:
					c.Attach(sessionLink{s: sc.Session()})
				case session.EventDisconnected:
					c.Detach()
				}
			}
		}
	}()
	return conn, nil
}
