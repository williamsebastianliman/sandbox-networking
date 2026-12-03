package netcode

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/williamsebastianliman/sandbox-networking/netcode/input"
	"github.com/williamsebastianliman/sandbox-networking/netcode/interaction"
	"github.com/williamsebastianliman/sandbox-networking/netcode/interest"
	"github.com/williamsebastianliman/sandbox-networking/netcode/replication"
	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/netcode/store"
	"github.com/williamsebastianliman/sandbox-networking/netcode/tick"
	"github.com/williamsebastianliman/sandbox-networking/netcode/world"
	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
	"github.com/williamsebastianliman/sandbox-networking/protocol/clock"
)

// InputPolicy configures server-side input buffering and fallback.
type InputPolicy[I any] struct {
	// Missing selects the missing continuous input policy.
	Missing sim.MissingInputPolicy
	// MissingTimeout is the number of ticks MissingRepeatLast repeats the
	// last input before switching to neutral; default 15.
	MissingTimeout int
	// DisconnectTimeout is the number of missing ticks after which neutral
	// input is always used; default 120.
	DisconnectTimeout int
	// MaxFutureTicks bounds how far ahead inputs are accepted; default 32.
	MaxFutureTicks int
	// Neutral is the neutral input.
	Neutral I
	// Predict synthesises missing input for MissingCustom.
	Predict func(last I, missed int) I
	// LateEvents selects what happens to events that arrive after their target tick.
	LateEvents input.LatePolicy
	// EventExpire is the default event validity window in ticks; default 30.
	EventExpire sim.Tick
}

// EntityType registers a non-player entity type with the server.
type EntityType struct {
	// Type is the replication type description.
	Type replication.Type
	// Position returns the position of an encoded state for interest
	// management; nil places entities at the origin.
	Position func(state []byte) world.Point
}

// ServerConfig configures a Server. Zero fields select defaults.
type ServerConfig[S any, I any] struct {
	// TickRate is the simulation rate in hertz; default 60.
	TickRate float64
	// SnapshotRate is the snapshot transmission rate in hertz; default 20.
	SnapshotRate float64
	// Simulation is the game's player simulation; required.
	Simulation sim.Simulation[S, I]
	// StateCodec encodes player state; required.
	StateCodec sim.Codec[S]
	// InputCodec decodes player input; required.
	InputCodec sim.Codec[I]
	// PlayerType describes the player entity type; zero selects id 1,
	// name "player", ModePredictedOwner with ByteDelta compression.
	PlayerType replication.Type
	// NewPlayer returns the initial state of a player joining a world; nil
	// selects the zero state.
	NewPlayer func(player sim.PlayerID, w sim.WorldID) S
	// Position returns a player's position for interest management.
	Position func(S) world.Point
	// Input configures input buffering and missing-input policies.
	Input InputPolicy[I]
	// Interest configures area-of-interest management.
	Interest interest.Config
	// DependencyRadius is the radius of regions a player's simulation may
	// touch, reported as snapshot region dependencies; default Interest.RegionRadius.
	DependencyRadius float64
	// MaxPlayers bounds connected players; default 1024.
	MaxPlayers int
	// InboxSize bounds queued inbound messages; default 8192.
	InboxSize int
	// MaxPendingRequests bounds queued interactions per player; default 64.
	MaxPendingRequests int
	// MaxRequestDelay bounds how many ticks an interaction waits for the
	// server to simulate the client tick it was issued at, so validation sees
	// the state the client predicted; default 60, negative runs every
	// request at the next tick.
	MaxRequestDelay int
	// BaselineHistory bounds sent snapshots retained per player as delta baselines; default 32.
	BaselineHistory int
	// ReconnectGrace is how long a disconnected player is kept for reconnection; default 30 s.
	ReconnectGrace time.Duration
	// MaxCatchUpSteps bounds simulation steps per scheduler update in Run; default 5.
	MaxCatchUpSteps int
	// Store persists interaction state; default in-memory.
	Store store.Store
	// PersistRegions writes patched regions to Store inside interaction transactions.
	PersistRegions bool
	// Permission is an optional global interaction permission callback.
	Permission interaction.Permission
	// AllowRegionSubscribe decides whether a player may explicitly subscribe
	// to a region beyond its area of interest; nil denies every explicit
	// subscription.
	AllowRegionSubscribe func(player sim.PlayerID, w sim.WorldID, region sim.RegionID) bool
	// MaxExplicitRegions bounds explicit region subscriptions per player; default 16.
	MaxExplicitRegions int
	// AllowJoin decides whether a player may join a world; nil allows all.
	AllowJoin func(player sim.PlayerID, w sim.WorldID) error
	// ResolveWorld loads a world for an unknown join name on the simulation goroutine.
	// It may register related worlds through the context. Its returned world is
	// registered automatically if the callback has not already registered it.
	ResolveWorld func(ctx *TickContext, name string) (*world.World, error)
	// OnTick runs on the simulation goroutine each tick after inputs and
	// interactions are processed and before players are simulated.
	OnTick func(t *TickContext)
	// OnEffect receives side effects emitted by authoritative steps.
	OnEffect func(sim.Effect)
	// Limits bounds protocol frame sizes.
	Limits protocol.Limits
	// Clock is the time source; default real time.
	Clock clock.Clock
	// Logger receives structured logs; default slog.Default().
	Logger *slog.Logger
}

// ServerStats is a snapshot of server counters.
type ServerStats struct {
	// Tick is the last simulated tick.
	Tick sim.Tick
	// Players is the number of known players.
	Players int
	// Connected is the number of connected players.
	Connected int
	// Entities is the number of live entities.
	Entities int
	// Worlds is the number of registered worlds.
	Worlds int
	// InputsReceived counts received input commands.
	InputsReceived uint64
	// DuplicateInputs counts redundant input copies ignored.
	DuplicateInputs uint64
	// LateInputs counts inputs rejected as too late.
	LateInputs uint64
	// FutureInputs counts inputs rejected as too far in the future.
	FutureInputs uint64
	// MissingInputs counts ticks simulated with fallback input.
	MissingInputs uint64
	// InputBuffered is the total number of buffered future inputs.
	InputBuffered int
	// EventsExecuted counts executed one-shot events.
	EventsExecuted uint64
	// EventDuplicates counts duplicate event copies ignored.
	EventDuplicates uint64
	// EventsRejected counts rejected or expired events.
	EventsRejected uint64
	// SnapshotsSent counts world snapshot datagrams sent.
	SnapshotsSent uint64
	// SnapshotParts counts snapshots that needed more than one datagram.
	SnapshotParts uint64
	// DeltaEntries counts delta-encoded snapshot entries.
	DeltaEntries uint64
	// FullEntries counts full snapshot entries.
	FullEntries uint64
	// RegionSnapshots counts region snapshots sent.
	RegionSnapshots uint64
	// RegionPatches counts region patches sent.
	RegionPatches uint64
	// Interactions are the interaction processor counters.
	Interactions interaction.Stats
	// InboxDropped counts inbound messages dropped by the bounded inbox.
	InboxDropped uint64
	// MalformedPayloads counts inputs or requests whose game payload failed to decode.
	MalformedPayloads uint64
	// SendErrors counts failed sends.
	SendErrors uint64
	// Scheduler are the real-time scheduler counters, including overruns.
	Scheduler tick.Stats
	// MaxStepDuration is the longest measured Step duration.
	MaxStepDuration time.Duration
}

type inboundKind uint8

const (
	inMessage inboundKind = iota
	inAttach
	inDetach
	inDo
)

type inbound struct {
	kind   inboundKind
	player sim.PlayerID
	msg    protocol.Message
	ch     protocol.Channel
	at     time.Time
	link   Link
	fn     func(*TickContext)
}

type pendingRequest struct {
	txn bool
	due sim.Tick
	req interaction.Request
}

type serverPlayer[S any, I any] struct {
	id             sim.PlayerID
	link           Link
	connected      bool
	disconnectedAt time.Time
	world          *world.World
	entity         *replication.Entity
	state          S
	inputs         *input.Buffer[I]
	events         *input.EventBuffer
	baselines      *replication.Baselines
	spawned        map[sim.EntityID]uint64
	regions        map[sim.RegionID]uint64
	explicit       map[sim.RegionID]struct{}
	pending        []pendingRequest
	evScratch      []sim.Event
	ackScratch     []input.EventResult
	pendingAcks    []input.EventResult
	oversized      map[sim.EntityID]uint64
	resyncAt       sim.Tick
	regionResync   map[sim.RegionID]sim.Tick
}

// Server is the authoritative multiplayer runtime. Registration methods
// must be called before Run or the first Step. Step and Run must not be
// called concurrently; Deliver, Attach, Detach, Do and Stats are safe for
// concurrent use.
type Server[S any, I any] struct {
	cfg      ServerConfig[S, I]
	clk      clock.Clock
	log      *slog.Logger
	codec    *protocol.Codec
	reg      *replication.Registry
	types    map[sim.EntityTypeID]EntityType
	ents     *replication.Set
	worlds   map[sim.WorldID]*world.World
	names    map[string]*world.World
	views    map[sim.WorldID]*world.View
	interest *interest.Manager
	inter    *interaction.Processor
	txns     *interaction.Processor
	players  map[sim.PlayerID]*serverPlayer[S, I]
	inbox    chan inbound
	snapDiv  tick.Divider
	dt       float64
	tick     sim.Tick
	effects  []sim.Effect
	started  bool
	sched    *tick.Scheduler

	start    time.Time
	stamp    atomic.Pointer[tickStamp]
	stopping chan struct{}
	stopOnce sync.Once
	linkMu   sync.RWMutex
	links    map[sim.PlayerID]Link

	statsMu sync.Mutex
	stats   ServerStats
	dropped atomic.Uint64
}

// NewServer returns a Server configured by cfg.
func NewServer[S any, I any](cfg ServerConfig[S, I]) (*Server[S, I], error) {
	if cfg.Simulation == nil || cfg.StateCodec == nil || cfg.InputCodec == nil {
		return nil, fmt.Errorf("netcode: Simulation, StateCodec and InputCodec are required")
	}
	if cfg.TickRate <= 0 {
		cfg.TickRate = 60
	}
	if cfg.SnapshotRate <= 0 {
		cfg.SnapshotRate = 20
	}
	if cfg.SnapshotRate > cfg.TickRate {
		cfg.SnapshotRate = cfg.TickRate
	}
	if cfg.PlayerType.ID == 0 {
		cfg.PlayerType = replication.Type{ID: 1, Name: "player", Mode: replication.ModePredictedOwner, Delta: replication.ByteDelta{}}
	}
	if cfg.MaxPlayers <= 0 {
		cfg.MaxPlayers = 1024
	}
	if cfg.InboxSize <= 0 {
		cfg.InboxSize = 8192
	}
	if cfg.MaxExplicitRegions <= 0 {
		cfg.MaxExplicitRegions = 16
	}
	if cfg.MaxPendingRequests <= 0 {
		cfg.MaxPendingRequests = 64
	}
	if cfg.MaxRequestDelay == 0 {
		cfg.MaxRequestDelay = 60
	}
	if cfg.ReconnectGrace <= 0 {
		cfg.ReconnectGrace = 30 * time.Second
	}
	if cfg.MaxCatchUpSteps <= 0 {
		cfg.MaxCatchUpSteps = 5
	}
	if cfg.Input.EventExpire == 0 {
		cfg.Input.EventExpire = 30
	}
	if cfg.DependencyRadius <= 0 {
		cfg.DependencyRadius = cfg.Interest.RegionRadius
	}
	if cfg.Store == nil {
		cfg.Store = store.NewMemory()
	}
	if cfg.Clock == nil {
		cfg.Clock = clock.Real()
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	s := &Server[S, I]{
		cfg:      cfg,
		clk:      cfg.Clock,
		log:      cfg.Logger,
		codec:    protocol.NewCodec(nil, cfg.Limits),
		reg:      replication.NewRegistry(),
		types:    map[sim.EntityTypeID]EntityType{},
		worlds:   map[sim.WorldID]*world.World{},
		names:    map[string]*world.World{},
		views:    map[sim.WorldID]*world.View{},
		interest: interest.NewManager(cfg.Interest),
		players:  map[sim.PlayerID]*serverPlayer[S, I]{},
		inbox:    make(chan inbound, cfg.InboxSize),
		snapDiv:  tick.NewDivider(cfg.TickRate, cfg.SnapshotRate),
		dt:       1 / cfg.TickRate,
		links:    map[sim.PlayerID]Link{},
	}
	if err := s.reg.Register(cfg.PlayerType); err != nil {
		return nil, err
	}
	s.ents = replication.NewSet(s.reg)
	var err error
	worlds := func(id sim.WorldID) *world.World { return s.worlds[id] }
	if s.inter, err = interaction.New(interaction.Config{Store: cfg.Store, Worlds: worlds, Permission: cfg.Permission, PersistRegions: cfg.PersistRegions}); err != nil {
		return nil, err
	}
	if s.txns, err = interaction.New(interaction.Config{Store: cfg.Store, RecordPrefix: "t:", Worlds: worlds, Permission: cfg.Permission, PersistRegions: cfg.PersistRegions}); err != nil {
		return nil, err
	}
	s.start = s.clk.Now()
	s.stamp.Store(&tickStamp{})
	s.stopping = make(chan struct{})
	return s, nil
}

// RegisterWorld adds an authoritative world. It returns an error after the
// server started or if the id is taken.
func (s *Server[S, I]) RegisterWorld(w *world.World) error {
	if s.started {
		return fmt.Errorf("netcode: RegisterWorld after start")
	}
	return s.registerWorlds(w)
}

// registerWorlds validates and installs a batch of worlds and their live views.
func (s *Server[S, I]) registerWorlds(worlds ...*world.World) error {
	ids := make(map[sim.WorldID]bool, len(worlds))
	names := make(map[string]bool, len(worlds))
	for _, w := range worlds {
		if w == nil {
			return fmt.Errorf("netcode: cannot register a nil world")
		}
		id, name := w.ID(), w.Name()
		if s.worlds[id] != nil || ids[id] {
			return fmt.Errorf("netcode: world %d already registered", id)
		}
		if name != "" && (s.names[name] != nil || names[name]) {
			return fmt.Errorf("netcode: world name %q already registered", name)
		}
		ids[id], names[name] = true, true
	}
	for _, w := range worlds {
		s.worlds[w.ID()] = w
		s.views[w.ID()] = w.View()
		if w.Name() != "" {
			s.names[w.Name()] = w
		}
	}
	return nil
}

// RegisterEntityType adds a non-player entity type. It returns an error
// after the server started or if the type is invalid.
func (s *Server[S, I]) RegisterEntityType(t EntityType) error {
	if s.started {
		return fmt.Errorf("netcode: RegisterEntityType after start")
	}
	if err := s.reg.Register(t.Type); err != nil {
		return err
	}
	s.types[t.Type.ID] = t
	return nil
}

// RegisterInteraction installs handler h for interaction kind with an
// optional per-kind permission callback.
func (s *Server[S, I]) RegisterInteraction(kind string, h interaction.Handler, perm interaction.Permission) error {
	if s.started {
		return fmt.Errorf("netcode: RegisterInteraction after start")
	}
	return s.inter.Register(kind, h, perm)
}

// RegisterTransaction installs handler h for transaction kind with an
// optional per-kind permission callback.
func (s *Server[S, I]) RegisterTransaction(kind string, h interaction.Handler, perm interaction.Permission) error {
	if s.started {
		return fmt.Errorf("netcode: RegisterTransaction after start")
	}
	return s.txns.Register(kind, h, perm)
}

// World returns the registered world id, or nil. It must only be used from
// the simulation goroutine once the server runs.
func (s *Server[S, I]) World(id sim.WorldID) *world.World { return s.worlds[id] }

// Tick returns the last simulated tick. It is safe for concurrent use.
func (s *Server[S, I]) Tick() sim.Tick { return s.stamp.Load().tick }

type tickStamp struct {
	tick sim.Tick
	ns   int64
}

// Attach connects player to link. Re-attaching a known player resumes it
// and resends all state. It is safe for concurrent use.
func (s *Server[S, I]) Attach(player sim.PlayerID, link Link) error {
	return s.AttachContext(context.Background(), player, link)
}

// AttachContext is Attach that gives up when ctx is done while the inbox is
// full. It returns ctx.Err(), ErrStopped or nil.
func (s *Server[S, I]) AttachContext(ctx context.Context, player sim.PlayerID, link Link) error {
	if player == 0 || link == nil {
		return fmt.Errorf("netcode: invalid attach")
	}
	s.linkMu.Lock()
	s.links[player] = link
	s.linkMu.Unlock()
	return s.enqueueControl(ctx, inbound{kind: inAttach, player: player, link: link, at: s.clk.Now()})
}

// Detach marks player disconnected; it is removed after ReconnectGrace. It
// is safe for concurrent use.
func (s *Server[S, I]) Detach(player sim.PlayerID) {
	_ = s.DetachContext(context.Background(), player)
}

// DetachContext is Detach that gives up when ctx is done while the inbox is
// full. It returns ctx.Err(), ErrStopped or nil.
func (s *Server[S, I]) DetachContext(ctx context.Context, player sim.PlayerID) error {
	s.linkMu.Lock()
	delete(s.links, player)
	s.linkMu.Unlock()
	return s.enqueueControl(ctx, inbound{kind: inDetach, player: player, at: s.clk.Now()})
}

// Do schedules fn to run on the simulation goroutine at the start of the
// next tick. It returns ErrDropped when the inbox is full.
func (s *Server[S, I]) Do(fn func(*TickContext)) error {
	return s.enqueue(inbound{kind: inDo, fn: fn})
}

// Deliver hands a decoded inbound message from player to the server. Time
// synchronisation requests are answered immediately; everything else is
// queued for the simulation goroutine. It returns ErrDropped when the inbox
// is full. It is safe for concurrent use.
func (s *Server[S, I]) Deliver(player sim.PlayerID, m protocol.Message, ch protocol.Channel) error {
	now := s.clk.Now()
	switch msg := m.(type) {
	case *protocol.TimeSyncRequest:
		return s.answerTimeSync(player, msg, now)
	case *protocol.Heartbeat, *protocol.HeartbeatAck:
		return nil
	}
	return s.enqueue(inbound{kind: inMessage, player: player, msg: m, ch: ch, at: now})
}

// enqueueControl adds a control event to the inbox, waiting for space until
// ctx is done or the server is stopped.
func (s *Server[S, I]) enqueueControl(ctx context.Context, in inbound) error {
	select {
	case s.inbox <- in:
		return nil
	case <-s.stopping:
		return ErrStopped
	case <-ctx.Done():
		return ctx.Err()
	}
}

// enqueue adds in to the inbox without blocking and returns ErrDropped when
// the inbox is full.
func (s *Server[S, I]) enqueue(in inbound) error {
	select {
	case s.inbox <- in:
		return nil
	default:
		s.dropped.Add(1)
		return ErrDropped
	}
}

// serverTickNow returns the current fractional server tick.
func (s *Server[S, I]) serverTickNow(now time.Time) float64 {
	st := s.stamp.Load()
	last := float64(st.tick)
	elapsed := float64(now.Sub(s.start).Nanoseconds()-st.ns) / 1e9
	frac := elapsed / s.dt
	if frac < 0 {
		frac = 0
	}
	if limit := float64(s.cfg.MaxCatchUpSteps); frac > limit {
		frac = limit
	}
	return last + frac
}

// answerTimeSync replies to a time synchronisation request.
func (s *Server[S, I]) answerTimeSync(player sim.PlayerID, m *protocol.TimeSyncRequest, now time.Time) error {
	s.linkMu.RLock()
	link := s.links[player]
	s.linkMu.RUnlock()
	if link == nil {
		return nil
	}
	t := s.serverTickNow(now)
	whole := math.Floor(t)
	ns := now.Sub(s.start).Nanoseconds()
	return link.Send(&protocol.TimeSyncResponse{
		RequestID:           m.RequestID,
		ClientSendTimeNs:    m.ClientSendTimeNs,
		ServerReceiveTimeNs: ns,
		ServerSendTimeNs:    ns,
		ServerTick:          uint64(whole),
		TickFraction:        uint16(math.Min((t-whole)*65536, 65535)),
	}, protocol.ChannelUnreliable)
}

// Stop makes blocked and future Attach and Detach calls return ErrStopped.
// Use it when the simulation loop is shut down permanently.
func (s *Server[S, I]) Stop() { s.stopOnce.Do(func() { close(s.stopping) }) }

// Run drives Step in real time until ctx is cancelled, with bounded catch-up.
func (s *Server[S, I]) Run(ctx context.Context) error {
	s.sched = tick.New(tick.Config{Rate: s.cfg.TickRate, MaxStepsPerUpdate: s.cfg.MaxCatchUpSteps, StartTick: s.tick})
	r := tick.Runner{Clock: s.clk, Scheduler: s.sched, Step: func(sim.Tick) { s.Step() }}
	err := r.Run(ctx)
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

// Step advances the authoritative simulation by exactly one tick and returns
// the new tick. It processes queued messages, interactions, the OnTick hook,
// player simulation and, when due, replication.
func (s *Server[S, I]) Step() sim.Tick {
	s.started = true
	began := s.clk.Now()
	s.drain()
	t := s.tick + 1
	s.processRequests(t)
	if s.cfg.OnTick != nil {
		s.cfg.OnTick(&TickContext{tick: t, srv: serverHooks(s)})
	}
	s.simulatePlayers(t)
	s.tick = t
	now := s.clk.Now()
	s.stamp.Store(&tickStamp{tick: t, ns: now.Sub(s.start).Nanoseconds()})
	if s.snapDiv.Due(t) {
		s.replicate(t)
	}
	s.expirePlayers(now)
	s.publishStats(s.clk.Now().Sub(began))
	return t
}

// drain processes every message queued before the call.
func (s *Server[S, I]) drain() {
	n := len(s.inbox)
	for i := 0; i < n; i++ {
		in := <-s.inbox
		switch in.kind {
		case inAttach:
			s.attach(in.player, in.link, in.at)
		case inDetach:
			if p := s.players[in.player]; p != nil {
				p.connected = false
				p.link = nil
				p.disconnectedAt = in.at
				if p.inputs != nil {
					p.inputs.SetConnected(false)
				}
			}
		case inDo:
			in.fn(&TickContext{tick: s.tick, srv: serverHooks(s)})
		case inMessage:
			if p := s.players[in.player]; p != nil && p.connected {
				s.handle(p, in.msg)
			}
		}
	}
}

// attach registers or resumes a player.
func (s *Server[S, I]) attach(id sim.PlayerID, link Link, at time.Time) {
	p := s.players[id]
	if p == nil {
		if len(s.players) >= s.cfg.MaxPlayers {
			_ = link.Send(&protocol.ErrorMessage{Code: protocol.ErrorCode(1), Message: "server full"}, protocol.ChannelReliable)
			return
		}
		p = &serverPlayer[S, I]{id: id}
		s.players[id] = p
	}
	p.link = link
	p.connected = true
	p.spawned = map[sim.EntityID]uint64{}
	p.regions = map[sim.RegionID]uint64{}
	if p.explicit == nil {
		p.explicit = map[sim.RegionID]struct{}{}
	}
	p.baselines = replication.NewBaselines(s.cfg.BaselineHistory)
	p.oversized = nil
	s.interest.Remove(id)
	if p.world != nil {
		s.resetInputs(p)
	}
	s.send(p, &protocol.TickConfiguration{
		SimulationRateHz: uint16(math.Round(s.cfg.TickRate)),
		SnapshotRateHz:   uint16(math.Round(s.cfg.SnapshotRate)),
		InputRateHz:      uint16(math.Round(s.cfg.TickRate / 2)),
		ReferenceTick:    uint64(s.tick),
		ReferenceTimeNs:  at.Sub(s.start).Nanoseconds(),
	}, protocol.ChannelReliable)
	if p.world != nil {
		s.send(p, &protocol.WorldJoinAccept{WorldID: uint32(p.world.ID()), PlayerEntityID: uint64(p.entity.ID), ServerTick: uint64(s.tick), Metadata: worldMeta(p.world)}, protocol.ChannelReliable)
		s.spawnTo(p, p.entity)
	}
}

// resetInputs replaces p's input and event buffers so a resynchronised
// client can restart its input and event numbering from the current tick.
func (s *Server[S, I]) resetInputs(p *serverPlayer[S, I]) {
	ip := s.cfg.Input
	p.inputs = input.NewBuffer(input.BufferConfig[I]{MaxFutureTicks: ip.MaxFutureTicks, Policy: ip.Missing, MissingTimeout: ip.MissingTimeout, DisconnectTimeout: ip.DisconnectTimeout, Neutral: ip.Neutral, Predict: ip.Predict}, s.tick)
	p.events = input.NewEventBuffer(input.EventBufferConfig{DefaultExpire: ip.EventExpire, MaxFutureTicks: sim.Tick(maxInt(ip.MaxFutureTicks, 32)), LatePolicy: ip.LateEvents}, s.tick)
	p.pendingAcks = nil
}

// worldMeta returns the metadata of w.
func worldMeta(w *world.World) []byte {
	_, md := w.Metadata()
	return md
}

// send transmits m to p and counts failures.
func (s *Server[S, I]) send(p *serverPlayer[S, I], m protocol.Message, ch protocol.Channel) bool {
	if p.link == nil {
		return false
	}
	if err := p.link.Send(m, ch); err != nil {
		s.statsMu.Lock()
		s.stats.SendErrors++
		s.statsMu.Unlock()
		return false
	}
	return true
}

// handle applies one inbound message from a connected player.
func (s *Server[S, I]) handle(p *serverPlayer[S, I], m protocol.Message) {
	switch msg := m.(type) {
	case *protocol.InputCommands:
		if p.inputs == nil {
			return
		}
		for _, c := range msg.Commands {
			in, err := s.cfg.InputCodec.Decode(c.Data)
			if err != nil {
				s.countMalformed()
				continue
			}
			p.inputs.Add(sim.Tick(c.Tick), in)
		}
	case *protocol.InputEvents:
		if p.events == nil {
			return
		}
		for _, e := range msg.Events {
			p.events.Add(sim.Event{ID: sim.EventID(e.EventID), Kind: e.Kind, Tick: sim.Tick(e.TargetTick), Expire: sim.Tick(e.ExpireTick), Data: e.Data})
		}
	case *protocol.SnapshotAcknowledgment:
		if p.world != nil && sim.WorldID(msg.WorldID) == p.world.ID() {
			p.baselines.Ack(sim.Tick(msg.Tick))
		}
	case *protocol.WorldJoin:
		s.join(p, msg)
	case *protocol.WorldLeave:
		if p.world != nil && sim.WorldID(msg.WorldID) == p.world.ID() {
			s.leave(p)
		}
	case *protocol.RegionSubscribe:
		if p.world == nil || sim.WorldID(msg.WorldID) != p.world.ID() {
			return
		}
		if s.cfg.AllowRegionSubscribe == nil {
			return
		}
		for _, r := range msg.Regions {
			if len(p.explicit) >= s.cfg.MaxExplicitRegions {
				break
			}
			id := sim.RegionID(r.Region)
			if _, _, ok := p.world.Region(id); ok && s.cfg.AllowRegionSubscribe(p.id, p.world.ID(), id) {
				p.explicit[id] = struct{}{}
			}
		}
	case *protocol.RegionUnsubscribe:
		for _, r := range msg.Regions {
			delete(p.explicit, sim.RegionID(r))
		}
	case *protocol.RegionResyncRequest:
		if p.world != nil && sim.WorldID(msg.WorldID) == p.world.ID() {
			s.resyncRegion(p, sim.RegionID(msg.RegionID), msg.HaveRevision)
		}
	case *protocol.StateResyncRequest:
		if p.world != nil && s.tick > p.resyncAt {
			p.resyncAt = s.tick + sim.Tick(s.cfg.TickRate/4)
			p.baselines.Reset()
			for id := range p.spawned {
				if e := s.ents.Get(id); e != nil {
					s.spawnTo(p, e)
				}
			}
		}
	case *protocol.InteractionRequest:
		s.queueRequest(p, false, msg.RequestID, msg.WorldID, msg.Tick, msg.Kind, msg.Data)
	case *protocol.TransactionRequest:
		s.queueRequest(p, true, msg.TransactionID, msg.WorldID, msg.Tick, msg.Kind, msg.Data)
	}
}

// countMalformed increments the malformed payload counter.
func (s *Server[S, I]) countMalformed() {
	s.statsMu.Lock()
	s.stats.MalformedPayloads++
	s.statsMu.Unlock()
}

// queueRequest buffers an interaction or transaction for the next tick. A
// request is only accepted for the world the player is currently in.
func (s *Server[S, I]) queueRequest(p *serverPlayer[S, I], txn bool, id uint64, w uint32, t uint64, kind string, data []byte) {
	if p.world == nil || sim.WorldID(w) != p.world.ID() {
		s.sendResult(p, txn, interaction.Result{RequestID: id, Status: interaction.StatusRejected, Tick: s.tick, Reason: "not in that world"})
		return
	}
	if len(kind) > maxKindLength {
		s.sendResult(p, txn, interaction.Result{RequestID: id, Status: interaction.StatusRejected, Tick: s.tick, Reason: "kind too long"})
		return
	}
	if len(p.pending) >= s.cfg.MaxPendingRequests {
		s.sendResult(p, txn, interaction.Result{RequestID: id, Status: interaction.StatusError, Tick: s.tick, Reason: "too many pending requests"})
		return
	}
	p.pending = append(p.pending, pendingRequest{txn: txn, due: s.requestDue(sim.Tick(t)), req: interaction.Request{ID: id, Player: p.id, World: sim.WorldID(w), Tick: sim.Tick(t), Kind: kind, Data: data}})
}

// requestDue returns the first tick at which a request issued at client tick
// t may run: after the server has simulated t, bounded by MaxRequestDelay.
func (s *Server[S, I]) requestDue(t sim.Tick) sim.Tick {
	next := s.tick + 1
	if s.cfg.MaxRequestDelay < 0 || t < next {
		return next
	}
	return min(t+1, next+sim.Tick(s.cfg.MaxRequestDelay))
}

const maxKindLength = 64

// join places p in the requested world.
func (s *Server[S, I]) join(p *serverPlayer[S, I], m *protocol.WorldJoin) {
	reject := func(reason string) {
		s.send(p, &protocol.WorldJoinReject{RequestID: m.RequestID, WorldID: m.WorldID, Reason: 1, Message: reason}, protocol.ChannelReliable)
	}
	w := s.worlds[sim.WorldID(m.WorldID)]
	if w == nil && m.Name != "" {
		var err error
		w, err = s.resolveWorld(m.Name)
		if err != nil {
			reject(err.Error())
			return
		}
	}
	if w == nil {
		reject("unknown world")
		return
	}
	if s.cfg.AllowJoin != nil {
		if err := s.cfg.AllowJoin(p.id, w.ID()); err != nil {
			reject(err.Error())
			return
		}
	}
	if p.world != nil {
		s.leave(p)
	}
	var st S
	if s.cfg.NewPlayer != nil {
		st = s.cfg.NewPlayer(p.id, w.ID())
	}
	data, err := s.cfg.StateCodec.Append(nil, st)
	if err != nil {
		reject("state encoding failed")
		return
	}
	e, err := s.entities().Spawn(s.cfg.PlayerType.ID, w.ID(), p.id, data, s.tick)
	if err != nil {
		reject(err.Error())
		return
	}
	p.world, p.entity, p.state = w, e, st
	s.resetInputs(p)
	p.explicit = map[sim.RegionID]struct{}{}
	s.send(p, &protocol.WorldJoinAccept{RequestID: m.RequestID, WorldID: uint32(w.ID()), PlayerEntityID: uint64(e.ID), ServerTick: uint64(s.tick), Metadata: worldMeta(w)}, protocol.ChannelReliable)
	s.spawnTo(p, e)
}

// resolveWorld returns the named world or calls the configured resolver and registers its result.
func (s *Server[S, I]) resolveWorld(name string) (*world.World, error) {
	if w := s.names[name]; w != nil || s.cfg.ResolveWorld == nil {
		return w, nil
	}
	w, err := s.cfg.ResolveWorld(&TickContext{tick: s.tick, srv: serverHooks(s)}, name)
	if err != nil || w == nil {
		return nil, err
	}
	if s.worlds[w.ID()] != w {
		if err := s.registerWorlds(w); err != nil {
			return nil, err
		}
	}
	return w, nil
}

// maxInt returns the larger of a and b.
func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// leave removes p from its world and despawns its entity everywhere.
func (s *Server[S, I]) leave(p *serverPlayer[S, I]) {
	if p.world == nil {
		return
	}
	if p.entity != nil {
		s.despawnEverywhere(p.entity.ID)
	}
	if len(p.regions) > 0 {
		ids := make([]uint64, 0, len(p.regions))
		for id := range p.regions {
			ids = append(ids, uint64(id))
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		s.send(p, &protocol.RegionUnsubscribe{WorldID: uint32(p.world.ID()), Regions: ids}, protocol.ChannelReliable)
	}
	for id := range p.spawned {
		s.send(p, &protocol.EntityDespawn{EntityID: uint64(id), Tick: uint64(s.tick)}, protocol.ChannelReliable)
	}
	p.spawned = map[sim.EntityID]uint64{}
	p.regions = map[sim.RegionID]uint64{}
	p.explicit = map[sim.RegionID]struct{}{}
	p.baselines = replication.NewBaselines(s.cfg.BaselineHistory)
	p.oversized = nil
	s.interest.Remove(p.id)
	p.world, p.entity, p.inputs, p.events = nil, nil, nil, nil
}

// entities returns the entity set, creating it on first use.
func (s *Server[S, I]) entities() *replication.Set {
	if s.ents == nil {
		s.ents = replication.NewSet(s.reg)
	}
	return s.ents
}

// despawnEverywhere removes entity id and notifies every player that saw it.
func (s *Server[S, I]) despawnEverywhere(id sim.EntityID) {
	if _, err := s.entities().Despawn(id); err != nil {
		return
	}
	for _, p := range s.players {
		if _, ok := p.spawned[id]; ok {
			p.baselines.Forget(id)
			if s.send(p, &protocol.EntityDespawn{EntityID: uint64(id), Tick: uint64(s.tick)}, protocol.ChannelReliable) {
				delete(p.spawned, id)
			}
		}
	}
}

// spawnTo sends a reliable spawn of e to p and reports whether it was
// queued. A failed spawn is retried at the next replication.
func (s *Server[S, I]) spawnTo(p *serverPlayer[S, I], e *replication.Entity) bool {
	t, _ := s.reg.Type(e.Type)
	p.baselines.Forget(e.ID)
	if !s.send(p, &protocol.EntitySpawn{EntityID: uint64(e.ID), TypeID: uint16(e.Type), WorldID: uint32(e.World), OwnerID: uint64(e.Owner), SyncMode: protocol.SyncMode(t.Mode), Tick: uint64(s.tick), State: e.State}, protocol.ChannelReliable) {
		delete(p.spawned, e.ID)
		return false
	}
	p.spawned[e.ID] = e.Version
	return true
}

// processRequests executes the queued interactions that are due at tick t,
// in arrival order, and broadcasts the resulting region patches. A request
// waits while an earlier one from the same player is not due yet, and is
// rejected when the player has left its world in the meantime.
func (s *Server[S, I]) processRequests(t sim.Tick) {
	for _, id := range s.playerIDs() {
		p := s.players[id]
		n := 0
		for n < len(p.pending) && p.pending[n].due <= t {
			n++
		}
		if n == 0 {
			continue
		}
		reqs := p.pending[:n:n]
		p.pending = append([]pendingRequest(nil), p.pending[n:]...)
		for _, pr := range reqs {
			if p.world == nil || p.world.ID() != pr.req.World {
				s.sendResult(p, pr.txn, interaction.Result{RequestID: pr.req.ID, Status: interaction.StatusRejected, Tick: t, Reason: "not in that world"})
				continue
			}
			proc := s.inter
			if pr.txn {
				proc = s.txns
			}
			res, patches := proc.Process(context.Background(), t, pr.req)
			s.sendResult(p, pr.txn, res)
			s.broadcastPatches(patches)
		}
	}
}

// sendResult sends an interaction or transaction result to p.
func (s *Server[S, I]) sendResult(p *serverPlayer[S, I], txn bool, r interaction.Result) {
	st := protocol.ResultCommitted
	switch {
	case r.Duplicate:
		st = protocol.ResultDuplicate
	case r.Status == interaction.StatusRejected:
		st = protocol.ResultRejected
	case r.Status == interaction.StatusError:
		st = protocol.ResultError
		if r.Reason != "too many pending requests" {
			s.log.Warn("netcode: interaction failed", "player", p.id, "request", r.RequestID, "err", r.Reason)
			r.Reason = "internal error"
		}
	}
	if txn {
		s.send(p, &protocol.TransactionResult{TransactionID: r.RequestID, Status: st, CommittedTick: uint64(r.Tick), Reason: r.Reason, Data: r.Data}, protocol.ChannelReliable)
		return
	}
	s.send(p, &protocol.InteractionResult{RequestID: r.RequestID, Status: st, CommittedTick: uint64(r.Tick), Reason: r.Reason, Data: r.Data}, protocol.ChannelReliable)
}

// broadcastPatches sends patches to every player subscribed to their regions.
func (s *Server[S, I]) broadcastPatches(patches []world.Patch) {
	for _, pt := range patches {
		for _, p := range s.players {
			if p.world == nil || p.world.ID() != pt.World {
				continue
			}
			if rev, ok := p.regions[pt.Region]; ok && rev == pt.Base {
				if s.send(p, &protocol.RegionPatch{WorldID: uint32(pt.World), RegionID: uint64(pt.Region), BaseRevision: pt.Base, NewRevision: pt.Revision, Tick: uint64(pt.Tick), Data: pt.Data}, protocol.ChannelReliable) {
					p.regions[pt.Region] = pt.Revision
					s.countPatch()
				}
			}
		}
	}
}

// countPatch increments the region patch counter.
func (s *Server[S, I]) countPatch() {
	s.statsMu.Lock()
	s.stats.RegionPatches++
	s.statsMu.Unlock()
}

// resyncRegion brings p's copy of region id up to date from revision have,
// at most once per quarter second per region.
func (s *Server[S, I]) resyncRegion(p *serverPlayer[S, I], id sim.RegionID, have uint64) {
	if _, ok := p.regions[id]; !ok {
		return
	}
	if p.regionResync == nil {
		p.regionResync = map[sim.RegionID]sim.Tick{}
	}
	if next, ok := p.regionResync[id]; ok && s.tick < next {
		return
	}
	for r := range p.regionResync {
		if _, ok := p.regions[r]; !ok {
			delete(p.regionResync, r)
		}
	}
	p.regionResync[id] = s.tick + sim.Tick(s.cfg.TickRate/4)
	if patches, ok := p.world.PatchesSince(id, have); ok && have > 0 {
		for _, pt := range patches {
			s.send(p, &protocol.RegionPatch{WorldID: uint32(pt.World), RegionID: uint64(pt.Region), BaseRevision: pt.Base, NewRevision: pt.Revision, Tick: uint64(pt.Tick), Data: pt.Data}, protocol.ChannelReliable)
			s.countPatch()
		}
		p.regions[id] = p.world.Revision(id)
		return
	}
	s.sendRegionSnapshot(p, id)
}

// sendRegionSnapshot sends the full content of region id to p.
func (s *Server[S, I]) sendRegionSnapshot(p *serverPlayer[S, I], id sim.RegionID) {
	data, rev, err := p.world.Snapshot(id)
	if err != nil {
		return
	}
	if s.send(p, &protocol.RegionSnapshot{WorldID: uint32(p.world.ID()), RegionID: uint64(id), Revision: rev, Tick: uint64(s.tick), Data: data}, protocol.ChannelReliable) {
		p.regions[id] = rev
		s.statsMu.Lock()
		s.stats.RegionSnapshots++
		s.statsMu.Unlock()
	}
}

// playerIDs returns the player ids in ascending order.
func (s *Server[S, I]) playerIDs() []sim.PlayerID {
	ids := make([]sim.PlayerID, 0, len(s.players))
	for id := range s.players {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// simulatePlayers runs the authoritative step of every player in a world.
func (s *Server[S, I]) simulatePlayers(t sim.Tick) {
	for _, id := range s.playerIDs() {
		p := s.players[id]
		if p.world == nil || p.entity == nil {
			continue
		}
		in, missing := p.inputs.Consume(t)
		p.evScratch = p.events.Take(t, p.evScratch[:0])
		ctx := sim.Context{Tick: t, DT: s.dt, Phase: sim.PhaseAuthoritative, Entity: p.entity.ID, Player: p.id, World: p.world.ID(), WorldView: s.views[p.world.ID()], Missing: missing}
		s.effects = s.effects[:0]
		ctx.SetEffectSink(&s.effects)
		p.state = s.cfg.Simulation.Step(&ctx, p.state, in, p.evScratch)
		if s.cfg.OnEffect != nil {
			for _, fx := range s.effects {
				s.cfg.OnEffect(fx)
			}
		}
		data, err := s.cfg.StateCodec.Append(p.entity.State[:0:0], p.state)
		if err != nil {
			s.log.Error("netcode: player state encoding failed", "player", p.id, "err", err)
			continue
		}
		_ = s.ents.SetState(p.entity.ID, data, false)
	}
}

// position returns the interest position of a player state.
func (s *Server[S, I]) position(st S) world.Point {
	if s.cfg.Position == nil {
		return world.Point{}
	}
	return s.cfg.Position(st)
}

// candidates returns the interest candidates of world w.
func (s *Server[S, I]) candidates(w sim.WorldID) []interest.Entity {
	ents := s.entities().InWorld(w)
	out := make([]interest.Entity, 0, len(ents))
	for _, e := range ents {
		c := interest.Entity{ID: e.ID, World: e.World, Owner: e.Owner}
		if e.Type == s.cfg.PlayerType.ID {
			if p := s.players[e.Owner]; p != nil {
				c.Pos = s.position(p.state)
			}
		} else if t, ok := s.types[e.Type]; ok && t.Position != nil {
			c.Pos = t.Position(e.State)
		}
		out = append(out, c)
	}
	return out
}

// replicate sends region, entity and input acknowledgment updates for tick t.
func (s *Server[S, I]) replicate(t sim.Tick) {
	cands := map[sim.WorldID][]interest.Entity{}
	for _, id := range s.playerIDs() {
		p := s.players[id]
		if !p.connected || p.world == nil {
			continue
		}
		wid := p.world.ID()
		if _, ok := cands[wid]; !ok {
			cands[wid] = s.candidates(wid)
		}
		s.replicateTo(p, t, cands[wid])
	}
	s.entities().ClearTeleports()
}

// replicateTo sends player p its updates for tick t.
func (s *Server[S, I]) replicateTo(p *serverPlayer[S, I], t sim.Tick, cands []interest.Entity) {
	pos := s.position(p.state)
	var all []sim.RegionID
	if p.world.Config().ReplicateWhole {
		all = p.world.RegionIDs()
	}
	up := s.interest.Compute(interest.Observer{Player: p.id, World: p.world.ID(), Pos: pos}, cands, p.world.Partition(), all)

	desired := map[sim.RegionID]struct{}{}
	for _, id := range up.Regions {
		desired[id] = struct{}{}
	}
	for id := range p.explicit {
		desired[id] = struct{}{}
	}
	for _, id := range sortedRegionKeys(desired) {
		if _, ok := p.regions[id]; !ok {
			if _, _, exists := p.world.Region(id); exists {
				s.sendRegionSnapshot(p, id)
			}
		}
	}
	var removed []uint64
	for id := range p.regions {
		if _, ok := desired[id]; !ok {
			removed = append(removed, uint64(id))
			delete(p.regions, id)
		}
	}
	if len(removed) > 0 {
		sort.Slice(removed, func(i, j int) bool { return removed[i] < removed[j] })
		s.send(p, &protocol.RegionUnsubscribe{WorldID: uint32(p.world.ID()), Regions: removed}, protocol.ChannelReliable)
	}

	visible := map[sim.EntityID]struct{}{}
	var snapEnts []*replication.Entity
	for _, id := range up.Visible {
		e := s.ents.Get(id)
		if e == nil {
			continue
		}
		ty, _ := s.reg.Type(e.Type)
		if ty.Mode == replication.ModeOwnerOnly && e.Owner != p.id {
			continue
		}
		visible[id] = struct{}{}
		if _, ok := p.spawned[id]; !ok {
			if !s.spawnTo(p, e) {
				continue
			}
		}
		if ty.Mode == replication.ModeReliable {
			if p.spawned[id] != e.Version {
				if s.send(p, &protocol.EntitySnapshot{WorldID: uint32(e.World), EntityID: uint64(e.ID), TypeID: uint16(e.Type), Tick: uint64(t), Flags: protocol.EntryFull, State: e.State}, protocol.ChannelReliable) {
					p.spawned[id] = e.Version
				}
			}
			continue
		}
		snapEnts = append(snapEnts, e)
	}
	for id := range p.spawned {
		if _, ok := visible[id]; !ok {
			p.baselines.Forget(id)
			if s.send(p, &protocol.EntityDespawn{EntityID: uint64(id), Tick: uint64(t)}, protocol.ChannelReliable) {
				delete(p.spawned, id)
				delete(p.oversized, id)
			}
		}
	}

	before := p.baselines.Stats()
	base, entries := p.baselines.Build(t, snapEnts, s.reg)
	after := p.baselines.Stats()
	var deps []protocol.RegionRevision
	if part := p.world.Partition(); part != nil && s.cfg.DependencyRadius > 0 {
		for _, d := range p.world.Deps(part.RegionsNear(pos, s.cfg.DependencyRadius)) {
			if _, ok := p.regions[d.Region]; ok {
				deps = append(deps, protocol.RegionRevision{Region: uint64(d.Region), Revision: d.Revision})
			}
		}
	}
	sent, parts := s.sendWorldSnapshot(p, t, base, entries, deps)
	s.sendInputAck(p, t)

	s.statsMu.Lock()
	s.stats.SnapshotsSent += uint64(sent)
	if parts > 1 {
		s.stats.SnapshotParts++
	}
	s.stats.DeltaEntries += after.DeltaEntries - before.DeltaEntries
	s.stats.FullEntries += after.FullEntries - before.FullEntries
	s.statsMu.Unlock()
}

// sortedRegionKeys returns the keys of m in ascending order.
func sortedRegionKeys(m map[sim.RegionID]struct{}) []sim.RegionID {
	out := make([]sim.RegionID, 0, len(m))
	for id := range m {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// sendWorldSnapshot splits entries into datagram-sized parts and sends them.
// Entries too large for any datagram are sent as reliable entity snapshots.
// It returns the number of datagrams sent and the part count.
func (s *Server[S, I]) sendWorldSnapshot(p *serverPlayer[S, I], t, base sim.Tick, entries []replication.Entry, deps []protocol.RegionRevision) (int, int) {
	msg := func(es []protocol.EntityEntry) *protocol.WorldSnapshot {
		return &protocol.WorldSnapshot{WorldID: uint32(p.world.ID()), Tick: uint64(t), BaselineTick: uint64(base), PartCount: 1, LastProcessedInputTick: uint64(p.inputs.LastConsumed()), RegionDeps: deps, Entries: es}
	}
	wire := make([]protocol.EntityEntry, 0, len(entries))
	for _, e := range entries {
		f := protocol.EntryFull
		if e.Flags&replication.EntryDelta != 0 {
			f = protocol.EntryDelta
		}
		if e.Flags&replication.EntryTeleport != 0 {
			f |= protocol.EntryTeleport
		}
		wire = append(wire, protocol.EntityEntry{EntityID: uint64(e.Entity), TypeID: uint16(e.Type), Flags: f, State: e.Data})
	}
	var parts [][]protocol.EntityEntry
	var split func(es []protocol.EntityEntry)
	split = func(es []protocol.EntityEntry) {
		if s.fits(msg(es)) {
			parts = append(parts, es)
			return
		}
		if len(es) == 1 {
			e := es[0]
			id := sim.EntityID(e.EntityID)
			p.baselines.Forget(id)
			p.baselines.Exclude(t, id)
			ent := s.ents.Get(id)
			if ent == nil {
				return
			}
			if v, ok := p.oversized[id]; ok && v == ent.Version && !e.Flags.Has(protocol.EntryTeleport) {
				return
			}
			full := &protocol.EntitySnapshot{WorldID: uint32(p.world.ID()), EntityID: e.EntityID, TypeID: e.TypeID, Tick: uint64(t), Flags: protocol.EntryFull | (e.Flags & protocol.EntryTeleport), State: ent.State}
			if s.send(p, full, protocol.ChannelReliable) {
				if p.oversized == nil {
					p.oversized = map[sim.EntityID]uint64{}
				}
				p.oversized[id] = ent.Version
			}
			return
		}
		mid := len(es) / 2
		split(es[:mid])
		split(es[mid:])
	}
	split(wire)
	if len(parts) == 0 {
		parts = append(parts, nil)
	}
	sent := 0
	for i, es := range parts {
		m := msg(es)
		m.PartIndex, m.PartCount = uint16(i), uint16(len(parts))
		if s.send(p, m, protocol.ChannelUnreliable) {
			sent++
		}
	}
	return sent, len(parts)
}

// fits reports whether m encodes within the datagram limit including an auth tag.
func (s *Server[S, I]) fits(m *protocol.WorldSnapshot) bool {
	m.PartCount = 0xFFFF
	_, err := s.codec.Encode(protocol.Header{}, m, protocol.ChannelUnreliable, fitsKey[:])
	m.PartCount = 1
	return err == nil
}

var fitsKey [32]byte

// maxAcksPerMessage bounds event acknowledgments per datagram so an
// INPUT_ACKNOWLEDGMENT always fits the default 1200-byte budget.
const maxAcksPerMessage = 48

// maxPendingAcks bounds event acknowledgments carried over to later ticks.
const maxPendingAcks = 4 * maxAcksPerMessage

// sendInputAck reports input and event acknowledgments to p, splitting event
// acknowledgments over several datagrams and keeping any that could not be
// sent for the next replication.
func (s *Server[S, I]) sendInputAck(p *serverPlayer[S, I], t sim.Tick) {
	if p.inputs == nil {
		return
	}
	p.pendingAcks = p.events.DrainAcks(p.pendingAcks)
	if over := len(p.pendingAcks) - maxPendingAcks; over > 0 {
		p.pendingAcks = append(p.pendingAcks[:0], p.pendingAcks[over:]...)
	}
	slack := p.inputs.Slack()
	ahead := int16(0)
	if slack.Samples > 0 {
		ahead = int16(math.Max(-32768, math.Min(32767, math.Round(slack.Min))))
	}
	for first := true; first || len(p.pendingAcks) > 0; first = false {
		n := len(p.pendingAcks)
		if n > maxAcksPerMessage {
			n = maxAcksPerMessage
		}
		acks := make([]protocol.EventAck, 0, n)
		for _, a := range p.pendingAcks[:n] {
			acks = append(acks, protocol.EventAck{EventID: uint64(a.ID), Status: wireEventStatus(a.Status), Tick: uint64(a.Tick)})
		}
		msg := &protocol.InputAcknowledgment{ServerTick: uint64(t), HighestContiguousTick: uint64(p.inputs.Ack()), HighestReceivedTick: uint64(p.inputs.Highest()), BufferAhead: ahead, Events: acks}
		if !s.send(p, msg, protocol.ChannelUnreliable) {
			return
		}
		p.pendingAcks = append(p.pendingAcks[:0], p.pendingAcks[n:]...)
	}
}

// wireEventStatus maps an input event status to its protocol value.
func wireEventStatus(st input.EventStatus) protocol.EventStatus {
	switch st {
	case input.EventExecuted:
		return protocol.EventExecuted
	case input.EventRejected:
		return protocol.EventRejected
	case input.EventExpired:
		return protocol.EventExpired
	}
	return protocol.EventAccepted
}

// expirePlayers removes players disconnected longer than ReconnectGrace.
func (s *Server[S, I]) expirePlayers(now time.Time) {
	for _, id := range s.playerIDs() {
		p := s.players[id]
		if !p.connected && now.Sub(p.disconnectedAt) >= s.cfg.ReconnectGrace {
			s.leave(p)
			delete(s.players, id)
			if err := s.inter.ForgetPlayer(context.Background(), id); err != nil {
				s.log.Warn("netcode: purging interaction records failed", "player", id, "err", err)
			}
			if err := s.txns.ForgetPlayer(context.Background(), id); err != nil {
				s.log.Warn("netcode: purging transaction records failed", "player", id, "err", err)
			}
		}
	}
}

// publishStats refreshes the concurrent stats snapshot.
func (s *Server[S, I]) publishStats(stepDur time.Duration) {
	s.statsMu.Lock()
	defer s.statsMu.Unlock()
	st := &s.stats
	st.Tick = s.tick
	st.Players = len(s.players)
	st.Connected, st.InputBuffered = 0, 0
	st.InputsReceived, st.DuplicateInputs, st.LateInputs, st.FutureInputs, st.MissingInputs = 0, 0, 0, 0, 0
	st.EventsExecuted, st.EventDuplicates, st.EventsRejected = 0, 0, 0
	for _, p := range s.players {
		if p.connected {
			st.Connected++
		}
		if p.inputs != nil {
			b := p.inputs.Stats()
			st.InputsReceived += b.Received
			st.DuplicateInputs += b.Duplicates
			st.LateInputs += b.Late
			st.FutureInputs += b.TooFarFuture
			st.MissingInputs += b.Missing
			st.InputBuffered += b.Buffered
		}
		if p.events != nil {
			e := p.events.Stats()
			st.EventsExecuted += e.Executed
			st.EventDuplicates += e.Duplicates
			st.EventsRejected += e.Rejected + e.Expired
		}
	}
	st.Entities = s.entities().Len()
	st.Worlds = len(s.worlds)
	st.Interactions = s.inter.Stats()
	st.InboxDropped = s.dropped.Load()
	if s.sched != nil {
		st.Scheduler = s.sched.Stats()
	}
	if stepDur > st.MaxStepDuration {
		st.MaxStepDuration = stepDur
	}
}

// Stats returns a snapshot of the server counters. Per-player input
// counters are cumulative only while the player stays in a world.
func (s *Server[S, I]) Stats() ServerStats {
	s.statsMu.Lock()
	defer s.statsMu.Unlock()
	return s.stats
}

// PlayerState returns the authoritative state of player and whether the
// player is in a world. It must only be called from the simulation goroutine
// (for example inside OnTick or Do) or while the server is not running.
func (s *Server[S, I]) PlayerState(player sim.PlayerID) (S, bool) {
	p := s.players[player]
	if p == nil || p.world == nil {
		var zero S
		return zero, false
	}
	return p.state, true
}
