package netsim

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"

	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
	"github.com/williamsebastianliman/sandbox-networking/protocol/clock"
	"github.com/williamsebastianliman/sandbox-networking/protocol/transport"
)

// Errors returned by the simulated network.
var (
	// ErrConnRefused reports a dial to an address without a listener.
	ErrConnRefused = errors.New("netsim: connection refused")
	// ErrAddrInUse reports a listen on an address already in use.
	ErrAddrInUse = errors.New("netsim: address in use")
	// ErrConnReset reports a stream broken by SeverStreams or a closed peer.
	ErrConnReset = errors.New("netsim: connection reset")
)

// Addr is an in-memory network address.
type Addr struct {
	// Host is the host name.
	Host string
	// Port is the port number.
	Port int
}

// Network returns "netsim".
func (Addr) Network() string { return "netsim" }

// String returns "host:port".
func (a Addr) String() string { return net.JoinHostPort(a.Host, strconv.Itoa(a.Port)) }

// ParseAddr parses "host:port" into an Addr.
func ParseAddr(s string) (Addr, error) {
	h, p, err := net.SplitHostPort(s)
	if err != nil {
		return Addr{}, fmt.Errorf("netsim: %w", err)
	}
	port, err := strconv.Atoi(p)
	if err != nil || port < 0 || port > 65535 {
		return Addr{}, fmt.Errorf("netsim: invalid port in %q", s)
	}
	return Addr{Host: h, Port: port}, nil
}

// Config sizes the simulated network. Zero fields select defaults.
type Config struct {
	// MaxDatagramSize is the datagram budget (default protocol.DefaultMaxDatagramSize).
	MaxDatagramSize int
	// StreamQueue is the number of in-flight messages per stream direction before Send blocks (default 256).
	StreamQueue int
	// PacketQueue is the number of queued datagrams per endpoint before new ones are dropped (default 4096).
	PacketQueue int
	// Backlog is the number of unaccepted connections per listener (default 64).
	Backlog int
}

// normalize returns c with defaults applied.
func (c Config) normalize() Config {
	if c.MaxDatagramSize <= 0 {
		c.MaxDatagramSize = protocol.DefaultMaxDatagramSize
	}
	if c.StreamQueue <= 0 {
		c.StreamQueue = 256
	}
	if c.PacketQueue <= 0 {
		c.PacketQueue = 4096
	}
	if c.Backlog <= 0 {
		c.Backlog = 64
	}
	return c
}

type hostPair struct{ from, to string }

type flowKey struct{ from, to string }

// Network is a simulated network of named hosts. Datagram flows apply
// per-flow lossy conditions; streams are reliable and ordered with latency,
// jitter and bandwidth. Use Host to obtain a transport.Network view bound to
// a host name.
type Network struct {
	clk  clock.Clock
	seed uint64
	cfg  Config

	mu            sync.Mutex
	packetDefault Conditions
	packetRules   map[hostPair]Conditions
	streamCond    Conditions
	listeners     map[string]*listener
	pconns        map[string]*packetConn
	flows         map[flowKey]*shaper
	ports         map[string]int
	streams       map[*streamConn]struct{}
	unroutable    uint64
}

// NewNetwork returns an empty network on clk (nil selects the real clock)
// whose randomness derives from seed.
func NewNetwork(clk clock.Clock, seed uint64, cfg Config) *Network {
	if clk == nil {
		clk = clock.Real()
	}
	return &Network{
		clk:         clk,
		seed:        seed,
		cfg:         cfg.normalize(),
		packetRules: make(map[hostPair]Conditions),
		listeners:   make(map[string]*listener),
		pconns:      make(map[string]*packetConn),
		flows:       make(map[flowKey]*shaper),
		ports:       make(map[string]int),
		streams:     make(map[*streamConn]struct{}),
	}
}

// Clock returns the network clock.
func (n *Network) Clock() clock.Clock { return n.clk }

// flowSeed derives a deterministic seed for a named flow.
func (n *Network) flowSeed(name string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(name))
	return n.seed ^ h.Sum64()
}

// packetCondLocked returns the conditions for datagrams from host a to host b.
func (n *Network) packetCondLocked(a, b string) Conditions {
	if c, ok := n.packetRules[hostPair{a, b}]; ok {
		return c
	}
	return n.packetDefault
}

// SetPacketConditions sets the default datagram conditions for all flows
// without a host-pair rule, including existing flows.
func (n *Network) SetPacketConditions(c Conditions) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.packetDefault = c
	n.refreshFlowsLocked()
}

// SetLinkConditions sets datagram conditions from host from to host to,
// overriding the default, including existing flows.
func (n *Network) SetLinkConditions(from, to string, c Conditions) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.packetRules[hostPair{from, to}] = c
	n.refreshFlowsLocked()
}

// ClearLinkConditions removes the host-pair rule from host from to host to.
func (n *Network) ClearLinkConditions(from, to string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.packetRules, hostPair{from, to})
	n.refreshFlowsLocked()
}

// refreshFlowsLocked reapplies conditions to existing flows.
func (n *Network) refreshFlowsLocked() {
	for k, s := range n.flows {
		a, _ := ParseAddr(k.from)
		b, _ := ParseAddr(k.to)
		s.cond = n.packetCondLocked(a.Host, b.Host)
	}
}

// SetStreamConditions sets latency, jitter, bandwidth and down windows of
// stream connections, including existing ones. Loss, duplication and
// reordering do not apply to streams.
func (n *Network) SetStreamConditions(c Conditions) {
	n.mu.Lock()
	n.streamCond = c
	conns := make([]*streamConn, 0, len(n.streams))
	for s := range n.streams {
		conns = append(conns, s)
	}
	n.mu.Unlock()
	for _, s := range conns {
		s.sendMu.Lock()
		s.sh.cond = c
		s.sendMu.Unlock()
	}
}

// SeverStreams abruptly breaks every stream connection with an endpoint on
// host, as a network outage or reset would. Both ends observe ErrConnReset.
// It returns the number of connections broken.
func (n *Network) SeverStreams(host string) int {
	n.mu.Lock()
	var hit []*streamConn
	for s := range n.streams {
		if s.local.Host == host || s.remote.Host == host {
			hit = append(hit, s)
		}
	}
	n.mu.Unlock()
	for _, s := range hit {
		s.reset()
	}
	return len(hit)
}

// PacketStats returns datagram counters aggregated over all flows.
func (n *Network) PacketStats() LinkStats {
	n.mu.Lock()
	defer n.mu.Unlock()
	var s LinkStats
	for _, f := range n.flows {
		s.add(f.stats)
	}
	return s
}

// FlowStats returns datagram counters for flows from host from to host to.
func (n *Network) FlowStats(from, to string) LinkStats {
	n.mu.Lock()
	defer n.mu.Unlock()
	var s LinkStats
	for k, f := range n.flows {
		a, _ := ParseAddr(k.from)
		b, _ := ParseAddr(k.to)
		if a.Host == from && b.Host == to {
			s.add(f.stats)
		}
	}
	return s
}

// Unroutable returns the number of datagrams sent to addresses without an endpoint.
func (n *Network) Unroutable() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.unroutable
}

// ephemeralLocked allocates an unused port on host.
func (n *Network) ephemeralLocked(host string) int {
	p := n.ports[host]
	if p < 49152 {
		p = 49152
	}
	for {
		key := Addr{host, p}.String()
		_, l := n.listeners[key]
		_, c := n.pconns[key]
		if !l && !c {
			n.ports[host] = p + 1
			return p
		}
		p++
		if p > 65535 {
			p = 49152
		}
	}
}

// Host returns a transport.Network view of the network for host name.
func (n *Network) Host(name string) *Host { return &Host{n: n, name: name} }

// Host is a transport.Network bound to one host name of a Network.
type Host struct {
	n    *Network
	name string
}

// Name returns the host name.
func (h *Host) Name() string { return h.name }

// resolve parses address, substituting the host name for an empty host.
func (h *Host) resolve(address string) (Addr, error) {
	a, err := ParseAddr(address)
	if err != nil {
		return Addr{}, err
	}
	if a.Host == "" {
		a.Host = h.name
	}
	return a, nil
}

// Listen starts a stream listener on address; port 0 selects an ephemeral port.
func (h *Host) Listen(ctx context.Context, address string) (transport.Listener, error) {
	a, err := h.resolve(address)
	if err != nil {
		return nil, err
	}
	n := h.n
	n.mu.Lock()
	defer n.mu.Unlock()
	if a.Port == 0 {
		a.Port = n.ephemeralLocked(a.Host)
	}
	key := a.String()
	if _, ok := n.listeners[key]; ok {
		return nil, fmt.Errorf("%w: %s", ErrAddrInUse, key)
	}
	l := &listener{n: n, addr: a, backlog: make(chan *streamConn, n.cfg.Backlog), done: make(chan struct{})}
	n.listeners[key] = l
	return l, nil
}

// Dial connects to the stream listener at address.
func (h *Host) Dial(ctx context.Context, address string) (transport.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a, err := h.resolve(address)
	if err != nil {
		return nil, err
	}
	n := h.n
	n.mu.Lock()
	l, ok := n.listeners[a.String()]
	if !ok {
		n.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrConnRefused, a)
	}
	local := Addr{Host: h.name, Port: n.ephemeralLocked(h.name)}
	n.ports[h.name] = local.Port + 1
	client := newStreamConn(n, local, a, n.streamCond)
	server := newStreamConn(n, a, local, n.streamCond)
	client.peer, server.peer = server, client
	n.streams[client] = struct{}{}
	n.streams[server] = struct{}{}
	n.mu.Unlock()
	select {
	case <-l.done:
	default:
		select {
		case l.backlog <- server:
			return client, nil
		default:
		}
	}
	n.mu.Lock()
	delete(n.streams, client)
	delete(n.streams, server)
	n.mu.Unlock()
	return nil, fmt.Errorf("%w: %s", ErrConnRefused, a)
}

// ListenPacket opens a datagram endpoint on address; port 0 selects an ephemeral port.
func (h *Host) ListenPacket(ctx context.Context, address string) (transport.PacketConn, error) {
	a, err := h.resolve(address)
	if err != nil {
		return nil, err
	}
	n := h.n
	n.mu.Lock()
	defer n.mu.Unlock()
	if a.Port == 0 {
		a.Port = n.ephemeralLocked(a.Host)
	}
	key := a.String()
	if _, ok := n.pconns[key]; ok {
		return nil, fmt.Errorf("%w: %s", ErrAddrInUse, key)
	}
	p := &packetConn{n: n, addr: a, in: newQueue[packet](n.clk), done: make(chan struct{})}
	n.pconns[key] = p
	return p, nil
}

// ResolvePacketAddr parses "host:port" into an Addr.
func (h *Host) ResolvePacketAddr(address string) (net.Addr, error) {
	a, err := h.resolve(address)
	if err != nil {
		return nil, err
	}
	return a, nil
}

type listener struct {
	n       *Network
	addr    Addr
	backlog chan *streamConn
	done    chan struct{}
	once    sync.Once
}

// Accept returns the next connection.
func (l *listener) Accept(ctx context.Context) (transport.Conn, error) {
	select {
	case c := <-l.backlog:
		return c, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-l.done:
		return nil, transport.ErrClosed
	}
}

// Close stops the listener and resets connections not yet accepted.
func (l *listener) Close() error {
	l.once.Do(func() {
		close(l.done)
		l.n.mu.Lock()
		delete(l.n.listeners, l.addr.String())
		l.n.mu.Unlock()
		for {
			select {
			case c := <-l.backlog:
				c.Close()
				continue
			default:
			}
			break
		}
	})
	return nil
}

// Addr returns the listening address.
func (l *listener) Addr() net.Addr { return l.addr }

const (
	streamData uint8 = iota
	streamEOF
	streamReset
)

type streamMsg struct {
	b    []byte
	kind uint8
}

type streamConn struct {
	n      *Network
	local  Addr
	remote Addr
	peer   *streamConn
	in     *queue[streamMsg]
	sendMu sync.Mutex
	sh     *shaper
	done   chan struct{}
	once   sync.Once
	broken atomic.Bool
	eof    atomic.Bool
}

// newStreamConn returns one end of a stream connection.
func newStreamConn(n *Network, local, remote Addr, c Conditions) *streamConn {
	return &streamConn{
		n:      n,
		local:  local,
		remote: remote,
		in:     newQueue[streamMsg](n.clk),
		sh:     newShaper(n.flowSeed("stream "+local.String()+">"+remote.String()), c, true),
		done:   make(chan struct{}),
	}
}

// Send schedules a copy of msg for in-order delivery, blocking while the
// peer has StreamQueue messages in flight.
func (c *streamConn) Send(ctx context.Context, msg []byte) error {
	cp := append([]byte(nil), msg...)
	for {
		select {
		case <-c.done:
			return transport.ErrClosed
		default:
		}
		if c.broken.Load() {
			return ErrConnReset
		}
		select {
		case <-c.peer.done:
			return ErrConnReset
		default:
		}
		ch := c.peer.in.changes()
		if c.peer.in.len() < c.n.cfg.StreamQueue {
			c.sendMu.Lock()
			at := c.sh.plan(c.n.clk.Now(), len(cp))[0]
			c.peer.in.push(at, streamMsg{b: cp})
			c.sendMu.Unlock()
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-c.done:
			return transport.ErrClosed
		case <-c.peer.done:
			return ErrConnReset
		}
	}
}

// TrySend schedules msg or returns transport.ErrQueueFull without blocking.
func (c *streamConn) TrySend(msg []byte) error {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.Send(ctx, msg); err != nil {
		if errors.Is(err, context.Canceled) {
			return transport.ErrQueueFull
		}
		return err
	}
	return nil
}

// Recv returns the next delivered message, io.EOF after the peer closed,
// ErrConnReset after a reset and transport.ErrClosed after a local Close.
func (c *streamConn) Recv(ctx context.Context) ([]byte, error) {
	if c.eof.Load() {
		return nil, io.EOF
	}
	if c.broken.Load() && c.in.len() == 0 {
		return nil, ErrConnReset
	}
	m, err := c.in.wait(ctx, c.done)
	if err != nil {
		if errors.Is(err, errClosed) {
			return nil, transport.ErrClosed
		}
		return nil, err
	}
	switch m.kind {
	case streamEOF:
		c.eof.Store(true)
		return nil, io.EOF
	case streamReset:
		c.broken.Store(true)
		return nil, ErrConnReset
	}
	return m.b, nil
}

// Close closes this end; the peer receives io.EOF after in-flight data.
func (c *streamConn) Close() error {
	c.once.Do(func() {
		if !c.broken.Load() {
			c.sendMu.Lock()
			at := c.sh.plan(c.n.clk.Now(), 0)[0]
			c.peer.in.push(at, streamMsg{kind: streamEOF})
			c.sendMu.Unlock()
		}
		close(c.done)
		c.n.mu.Lock()
		delete(c.n.streams, c)
		c.n.mu.Unlock()
	})
	return nil
}

// reset breaks this end immediately.
func (c *streamConn) reset() {
	if c.broken.Swap(true) {
		return
	}
	c.in.push(c.n.clk.Now(), streamMsg{kind: streamReset})
}

// LocalAddr returns the local address.
func (c *streamConn) LocalAddr() net.Addr { return c.local }

// RemoteAddr returns the remote address.
func (c *streamConn) RemoteAddr() net.Addr { return c.remote }

type packet struct {
	b    []byte
	from Addr
	flow flowKey
}

type packetConn struct {
	n    *Network
	addr Addr
	in   *queue[packet]
	done chan struct{}
	once sync.Once
}

// SendTo schedules a copy of b for addr under the flow conditions. Datagrams
// to addresses without an endpoint are silently dropped, as with UDP.
func (p *packetConn) SendTo(ctx context.Context, b []byte, addr net.Addr) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-p.done:
		return transport.ErrClosed
	default:
	}
	n := p.n
	if len(b) > n.cfg.MaxDatagramSize {
		return fmt.Errorf("%w: %d bytes, budget %d", transport.ErrDatagramTooLarge, len(b), n.cfg.MaxDatagramSize)
	}
	dst, err := ParseAddr(addr.String())
	if err != nil {
		return err
	}
	key := flowKey{p.addr.String(), dst.String()}
	n.mu.Lock()
	target, ok := n.pconns[key.to]
	if !ok {
		n.unroutable++
		n.mu.Unlock()
		return nil
	}
	f, ok := n.flows[key]
	if !ok {
		f = newShaper(n.flowSeed(key.from+">"+key.to), n.packetCondLocked(p.addr.Host, dst.Host), false)
		n.flows[key] = f
	}
	times := f.plan(n.clk.Now(), len(b))
	if len(times) > 0 && target.in.len()+len(times) > n.cfg.PacketQueue {
		f.stats.Dropped++
		f.stats.DroppedQueue++
		times = nil
	}
	n.mu.Unlock()
	for _, at := range times {
		target.in.push(at, packet{b: append([]byte(nil), b...), from: p.addr, flow: key})
	}
	return nil
}

// RecvFrom returns the next delivered datagram and its source.
func (p *packetConn) RecvFrom(ctx context.Context) ([]byte, net.Addr, error) {
	pk, err := p.in.wait(ctx, p.done)
	if err != nil {
		if errors.Is(err, errClosed) {
			return nil, nil, transport.ErrClosed
		}
		return nil, nil, err
	}
	p.n.mu.Lock()
	if f, ok := p.n.flows[pk.flow]; ok {
		f.stats.Delivered++
		f.stats.BytesDelivered += uint64(len(pk.b))
	}
	p.n.mu.Unlock()
	return pk.b, pk.from, nil
}

// Close closes the endpoint and releases its address.
func (p *packetConn) Close() error {
	p.once.Do(func() {
		close(p.done)
		p.n.mu.Lock()
		if p.n.pconns[p.addr.String()] == p {
			delete(p.n.pconns, p.addr.String())
		}
		p.n.mu.Unlock()
	})
	return nil
}

// LocalAddr returns the local address.
func (p *packetConn) LocalAddr() net.Addr { return p.addr }
