// Package nettest runs a netcode Server and Clients over a deterministic
// simulated network driven by a virtual clock. Every packet is encoded with
// the real wire format, passes through netsim links with configurable
// latency, jitter, loss, duplication, reordering and outages, and is decoded
// on the other side, so tests and headless demos exercise the full stack
// without sockets or real-time sleeps.
package nettest

import (
	"fmt"
	"time"

	netcode "github.com/williamsebastianliman/sandbox-networking/netcode"
	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/netcode/tick"
	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
	"github.com/williamsebastianliman/sandbox-networking/protocol/clock"
	"github.com/williamsebastianliman/sandbox-networking/protocol/netsim"
)

// Conditions are the impairments of one link direction.
type Conditions = netsim.Conditions

// Path describes the network between one client and the server.
type Path struct {
	// Up applies to datagrams from the client to the server.
	Up Conditions
	// Down applies to datagrams from the server to the client.
	Down Conditions
}

// Symmetric returns a Path with the same conditions in both directions.
func Symmetric(c Conditions) Path { return Path{Up: c, Down: c} }

// Config configures a Harness.
type Config struct {
	// Seed makes all impairments reproducible.
	Seed uint64
	// TickRate is the server simulation rate; default 60.
	TickRate float64
	// FrameRate is the client update and presentation rate; default 120.
	FrameRate float64
	// Resolution is the virtual time step; default 1 ms.
	Resolution time.Duration
}

type peer[S any, I any] struct {
	id                     sim.PlayerID
	client                 *netcode.Client[S, I]
	cw, sw                 *netcode.Wire
	upU, upR, downU, downR *netsim.Link
	attached               bool
	onFrame                func(c *netcode.Client[S, I], p netcode.Presentation[S])
}

type linkSender struct {
	clk   clock.Clock
	wire  *netcode.Wire
	unrel *netsim.Link
	rel   *netsim.Link
}

// Send encodes m with the wire and submits it to the link of channel ch.
func (l *linkSender) Send(m protocol.Message, ch protocol.Channel) error {
	b, err := l.wire.Encode(m, ch, l.clk.Now())
	if err != nil {
		return err
	}
	if ch == protocol.ChannelReliable {
		l.rel.Send(b)
	} else {
		l.unrel.Send(b)
	}
	return nil
}

// LinkStats returns the wire counters.
func (l *linkSender) LinkStats() netcode.LinkStats { return l.wire.LinkStats() }

// Harness wires one server and several clients over simulated links.
type Harness[S any, I any] struct {
	cfg    Config
	Clock  *clock.Manual
	Server *netcode.Server[S, I]
	peers  []*peer[S, I]
	sched  *tick.Scheduler
	frames *tick.Every
	seed   uint64
	now    time.Duration
}

// New returns a harness around server, which must have been created with
// clk as its Clock.
func New[S any, I any](cfg Config, clk *clock.Manual, server *netcode.Server[S, I]) *Harness[S, I] {
	if cfg.TickRate <= 0 {
		cfg.TickRate = 60
	}
	if cfg.FrameRate <= 0 {
		cfg.FrameRate = 120
	}
	if cfg.Resolution <= 0 {
		cfg.Resolution = time.Millisecond
	}
	return &Harness[S, I]{
		cfg:    cfg,
		Clock:  clk,
		Server: server,
		sched:  tick.New(tick.Config{Rate: cfg.TickRate, MaxStepsPerUpdate: 8}),
		frames: tick.NewEvery(cfg.FrameRate, 1),
		seed:   cfg.Seed,
	}
}

// AddClient connects client as player id over path and returns its index.
// The client must use the harness clock.
func (h *Harness[S, I]) AddClient(id sim.PlayerID, client *netcode.Client[S, I], path Path) int {
	h.seed++
	p := &peer[S, I]{
		id:     id,
		client: client,
		cw:     netcode.NewWire(nil, uint64(id), nil),
		sw:     netcode.NewWire(nil, uint64(id), nil),
		upU:    netsim.NewLink(h.Clock, h.seed*4+1, path.Up),
		upR:    netsim.NewReliableLink(h.Clock, h.seed*4+2, Conditions{Latency: path.Up.Latency, Jitter: path.Up.Jitter}),
		downU:  netsim.NewLink(h.Clock, h.seed*4+3, path.Down),
		downR:  netsim.NewReliableLink(h.Clock, h.seed*4+4, Conditions{Latency: path.Down.Latency, Jitter: path.Down.Jitter}),
	}
	h.peers = append(h.peers, p)
	h.Reconnect(len(h.peers) - 1)
	return len(h.peers) - 1
}

// Disconnect detaches the client at index from the server on both sides.
func (h *Harness[S, I]) Disconnect(index int) {
	p := h.peers[index]
	if !p.attached {
		return
	}
	p.attached = false
	p.client.Detach()
	h.Server.Detach(p.id)
}

// Reconnect attaches the client at index to the server; a previously known
// player resumes and receives a full resynchronisation.
func (h *Harness[S, I]) Reconnect(index int) {
	p := h.peers[index]
	if p.attached {
		return
	}
	p.attached = true
	p.client.Attach(&linkSender{clk: h.Clock, wire: p.cw, unrel: p.upU, rel: p.upR})
	if err := h.Server.Attach(p.id, &linkSender{clk: h.Clock, wire: p.sw, unrel: p.downU, rel: p.downR}); err != nil {
		panic(fmt.Sprintf("nettest: attach: %v", err))
	}
}

// OnFrame installs a callback invoked after each client frame with the
// client's presentation.
func (h *Harness[S, I]) OnFrame(index int, fn func(c *netcode.Client[S, I], p netcode.Presentation[S])) {
	h.peers[index].onFrame = fn
}

// Client returns the client at index.
func (h *Harness[S, I]) Client(index int) *netcode.Client[S, I] { return h.peers[index].client }

// SetPath changes the network conditions of the client at index.
func (h *Harness[S, I]) SetPath(index int, path Path) {
	p := h.peers[index]
	p.upU.SetConditions(path.Up)
	p.downU.SetConditions(path.Down)
}

// LinkStats returns the netsim counters of the client at index for the
// up and down datagram links.
func (h *Harness[S, I]) LinkStats(index int) (up, down netsim.LinkStats) {
	p := h.peers[index]
	return p.upU.Stats(), p.downU.Stats()
}

// Elapsed returns the virtual time simulated so far.
func (h *Harness[S, I]) Elapsed() time.Duration { return h.now }

// Run advances virtual time by d, delivering packets, stepping the server
// at its tick rate and updating clients at the frame rate.
func (h *Harness[S, I]) Run(d time.Duration) {
	end := h.now + d
	for h.now < end {
		step := h.cfg.Resolution
		if h.now+step > end {
			step = end - h.now
		}
		h.Clock.Advance(step)
		h.now += step
		h.deliver()
		for n := h.sched.Advance(step); n > 0; n-- {
			h.Server.Step()
		}
		if h.frames.Advance(step) > 0 {
			for _, p := range h.peers {
				p.client.Update()
				if p.onFrame != nil {
					p.onFrame(p.client, p.client.Presentation())
				}
			}
		}
	}
}

// RunUntil advances time until cond returns true or max elapses and reports
// whether cond became true.
func (h *Harness[S, I]) RunUntil(max time.Duration, cond func() bool) bool {
	end := h.now + max
	for h.now < end {
		if cond() {
			return true
		}
		h.Run(10 * time.Millisecond)
	}
	return cond()
}

// deliver moves due packets from every link to their receivers.
func (h *Harness[S, I]) deliver() {
	now := h.Clock.Now()
	for _, p := range h.peers {
		for _, pair := range []struct {
			l  *netsim.Link
			ch protocol.Channel
		}{{p.upR, protocol.ChannelReliable}, {p.upU, protocol.ChannelUnreliable}} {
			for _, b := range pair.l.Poll() {
				if m, ok, err := p.sw.Decode(b, pair.ch, now); err == nil && ok {
					_ = h.Server.Deliver(p.id, m, pair.ch)
				}
			}
		}
		for _, pair := range []struct {
			l  *netsim.Link
			ch protocol.Channel
		}{{p.downR, protocol.ChannelReliable}, {p.downU, protocol.ChannelUnreliable}} {
			for _, b := range pair.l.Poll() {
				if m, ok, err := p.cw.Decode(b, pair.ch, now); err == nil && ok {
					_ = p.client.Deliver(m, pair.ch)
				}
			}
		}
	}
}
