package netcode

import (
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/williamsebastianliman/sandbox-networking/netcode/input"
	"github.com/williamsebastianliman/sandbox-networking/netcode/interp"
	"github.com/williamsebastianliman/sandbox-networking/netcode/mathx"
	"github.com/williamsebastianliman/sandbox-networking/netcode/prediction"
	"github.com/williamsebastianliman/sandbox-networking/netcode/replication"
	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/netcode/smoothing"
	"github.com/williamsebastianliman/sandbox-networking/netcode/tick"
	"github.com/williamsebastianliman/sandbox-networking/netcode/timesync"
	"github.com/williamsebastianliman/sandbox-networking/netcode/world"
	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
	"github.com/williamsebastianliman/sandbox-networking/protocol/clock"
)

// RemoteType describes how a client decodes and presents a non-player entity type.
type RemoteType struct {
	// Type is the replication type, identical to the server registration.
	Type replication.Type
	// Decode decodes an encoded state.
	Decode func(state []byte) (any, error)
	// Interpolate blends two decoded states; nil presents discrete steps.
	Interpolate func(a, b any, alpha float64) any
}

// ClientConfig configures a Client. Zero fields select defaults.
type ClientConfig[S any, I any] struct {
	// TickRate is the simulation rate in hertz; default 60.
	TickRate float64
	// InputRate is the input transmission rate in hertz; default 30.
	InputRate float64
	// SnapshotRate is the expected server snapshot rate in hertz; default 20.
	SnapshotRate float64
	// Simulation is the same simulation the server runs; required.
	Simulation sim.Simulation[S, I]
	// StateCodec decodes player state; required.
	StateCodec sim.Codec[S]
	// InputCodec encodes player input; required.
	InputCodec sim.Codec[I]
	// StateOps copies and compares player state for reconciliation.
	StateOps sim.StateOps[S]
	// PlayerType must equal the server's player type; zero selects the same default.
	PlayerType replication.Type
	// Tolerance is the largest prediction error treated as a match.
	Tolerance float64
	// Position returns the visual position of a player state, used for
	// correction smoothing; nil disables smoothing.
	Position func(S) mathx.Vec3
	// Interpolate blends remote player states; nil presents discrete steps.
	Interpolate func(a, b S, alpha float64) S
	// Extrapolate extrapolates remote player states during buffer underruns.
	Extrapolate interp.Extrapolator[S]
	// Underrun selects the interpolation underrun policy.
	Underrun interp.UnderrunPolicy
	// MaxExtrapolation caps extrapolation; default 250 ms.
	MaxExtrapolation time.Duration
	// RemoteTypes describes the non-player entity types.
	RemoteTypes []RemoteType
	// Smoothing configures visual correction smoothing.
	Smoothing smoothing.Config
	// RegionFactory decodes world regions; nil disables world replication.
	RegionFactory world.RegionFactory
	// Partition maps positions to regions on the client.
	Partition world.Partitioner
	// HistoryCapacity bounds predicted history; default 256.
	HistoryCapacity int
	// MaxRollbackTicks bounds reconciliation replay; default HistoryCapacity.
	MaxRollbackTicks int
	// MaxDeferrals bounds consecutive deferred reconciliations; default 12.
	MaxDeferrals int
	// MaxDeferTicks bounds how long a reconciliation may stay deferred; default 60.
	MaxDeferTicks int
	// DependencyTimeout is how long unsatisfied region dependencies are
	// awaited before a region resynchronisation is requested; default 500 ms.
	DependencyTimeout time.Duration
	// EventExpire is the validity window of one-shot events in ticks; default 30.
	EventExpire sim.Tick
	// Redundancy configures input redundancy.
	Redundancy input.SenderConfig
	// TimeSync configures the server clock estimator.
	TimeSync timesync.Config
	// Prediction configures the prediction lead controller.
	Prediction timesync.PredictionConfig
	// Interpolation configures the adaptive interpolation delay.
	Interpolation timesync.InterpolationConfig
	// InboxSize bounds queued inbound messages; default 4096.
	InboxSize int
	// Limits bounds protocol frame sizes.
	Limits protocol.Limits
	// Clock is the time source; default real time.
	Clock clock.Clock
	// Logger receives structured logs; default slog.Default().
	Logger *slog.Logger
	// OnEffect receives side effects of first-time predictions.
	OnEffect func(sim.Effect)
	// OnCorrection receives every reconciliation that changed the local state.
	OnCorrection func(Correction)
	// OnEventStatus receives one-shot event status changes.
	OnEventStatus func(input.EventResult)
	// OnResult receives interaction and transaction results.
	OnResult func(Result)
	// OnWorldJoinAccept receives an accepted join or a resumed membership during Update.
	// The callback must not call Client methods.
	OnWorldJoinAccept func(protocol.WorldJoinAccept)
	// OnWorldJoinReject receives a rejected join during Update.
	// The callback must not call Client methods.
	OnWorldJoinReject func(protocol.WorldJoinReject)
}

// Correction describes a reconciliation that changed the predicted state.
type Correction struct {
	// Outcome is the reconciliation outcome.
	Outcome prediction.Outcome
	// AuthTick is the authoritative snapshot tick.
	AuthTick sim.Tick
	// Tick is the predicted tick after reconciliation.
	Tick sim.Tick
	// Error is the prediction error at AuthTick.
	Error float64
	// ReplayedTicks is the number of re-simulated ticks.
	ReplayedTicks int
	// Magnitude is the visual position change.
	Magnitude float64
}

// Result is an interaction or transaction result received from the server.
type Result struct {
	// Transaction reports a transaction result rather than an interaction result.
	Transaction bool
	// RequestID is the request id.
	RequestID uint64
	// Status is the protocol result status.
	Status protocol.ResultStatus
	// Tick is the authoritative tick of the outcome.
	Tick sim.Tick
	// Reason explains a rejection.
	Reason string
	// Data is the response payload.
	Data []byte
}

// LocalPresentation is the presentation of the locally predicted player.
type LocalPresentation[S any] struct {
	// Entity is the player entity id.
	Entity sim.EntityID
	// Tick is the newest predicted tick.
	Tick sim.Tick
	// State is the newest predicted simulation state.
	State S
	// Previous is the predicted state of the preceding tick.
	Previous S
	// Alpha is the fraction of time elapsed towards the next predicted tick.
	Alpha float64
	// Position is the smoothed visual position.
	Position mathx.Vec3
	// Offset is the remaining visual correction offset.
	Offset mathx.Vec3
}

// RemoteEntity is the presentation of a replicated remote entity.
type RemoteEntity struct {
	// ID is the entity id.
	ID sim.EntityID
	// Type is the entity type id.
	Type sim.EntityTypeID
	// Owner is the owning player, or 0.
	Owner sim.PlayerID
	// Value is the decoded presented state; the player type yields S.
	Value any
	// Tick is the tick of the newest state for latest-only types.
	Tick sim.Tick
	// Interpolated reports that the value came from the interpolation buffer.
	Interpolated bool
	// Info describes interpolation for interpolated entities.
	Info interp.SampleInfo
}

// Presentation is the render-ready state of a client at one instant.
type Presentation[S any] struct {
	// Local is the predicted local player, nil before it spawned.
	Local *LocalPresentation[S]
	// InterpolationTick is the fractional tick at which remote entities are presented.
	InterpolationTick float64
	// Remote lists the presented remote entities ordered by id.
	Remote []RemoteEntity
}

// RemoteState returns the value of a remote player entity as S.
func RemoteState[S any](e RemoteEntity) (S, bool) {
	v, ok := e.Value.(S)
	return v, ok
}

// ClientStats is a snapshot of client counters.
type ClientStats struct {
	// Link are the transport counters, when the link reports them.
	Link LinkStats
	// Synced reports that the server clock estimate is valid.
	Synced bool
	// RTT is the smoothed time-sync round-trip time.
	RTT time.Duration
	// OneWay is the estimated one-way latency.
	OneWay time.Duration
	// Jitter is the RTT variation.
	Jitter time.Duration
	// EstimatedServerTick is the estimated current fractional server tick.
	EstimatedServerTick float64
	// PredictedTick is the newest predicted tick.
	PredictedTick sim.Tick
	// InterpolationTick is the current remote presentation tick.
	InterpolationTick float64
	// PredictionLead is the current prediction lead in ticks.
	PredictionLead float64
	// InterpolationDelay is the current interpolation delay in ticks.
	InterpolationDelay float64
	// PlaybackRate is the interpolation playback rate.
	PlaybackRate float64
	// InputBuffer is the number of unacknowledged input commands.
	InputBuffer int
	// InputRedundancy is the current input redundancy window.
	InputRedundancy int
	// PendingEvents is the number of unacknowledged one-shot events.
	PendingEvents int
	// SnapshotBuffer is the number of buffered remote snapshots.
	SnapshotBuffer int
	// SnapshotsReceived counts received snapshot datagrams.
	SnapshotsReceived uint64
	// SnapshotsComplete counts fully received snapshot ticks.
	SnapshotsComplete uint64
	// MissingBaselines counts snapshots whose delta baseline was unavailable.
	MissingBaselines uint64
	// Prediction are the predictor counters, including reconciliations,
	// corrections, replayed ticks and prediction error.
	Prediction prediction.Stats
	// Smoothing are the visual correction counters.
	Smoothing smoothing.Stats
	// Interpolation are the interpolation buffer counters, including
	// underruns and extrapolation time.
	Interpolation interp.Stats
	// World are the world replica counters.
	World world.ReplicaStats
	// InboxDropped counts inbound messages dropped by the bounded inbox.
	InboxDropped uint64
	// MalformedPayloads counts states that failed to decode.
	MalformedPayloads uint64
}

type remoteValue struct {
	typ sim.EntityTypeID
	v   any
}

type remoteInfo struct {
	typ   sim.EntityTypeID
	owner sim.PlayerID
	mode  replication.SyncMode
	tick  sim.Tick
	value any
}

type partial struct {
	got   map[uint16]struct{}
	count uint16
	bad   bool
}

type clientInbound struct {
	msg protocol.Message
	at  time.Time
}

// Client is the client-side multiplayer runtime. All methods are safe for
// concurrent use; Update and Presentation are normally called from the game
// loop and Deliver from network goroutines.
type Client[S any, I any] struct {
	cfg    ClientConfig[S, I]
	clk    clock.Clock
	log    *slog.Logger
	codec  *protocol.Codec
	reg    *replication.Registry
	rtypes map[sim.EntityTypeID]RemoteType

	mu        sync.Mutex
	link      Link
	inbox     chan clientInbound
	dropped   uint64
	start     time.Time
	est       *timesync.Estimator
	pclock    *timesync.PredictionClock
	iclock    *timesync.InterpolationClock
	sender    *input.Sender[I]
	events    *input.EventSender
	evByTick  map[sim.Tick][]sim.Event
	current   I
	pred      *prediction.Predictor[S, I]
	prevState S
	alpha     float64
	corrector *smoothing.Corrector[mathx.Vec3]
	receiver  *replication.Receiver
	remotes   *interp.EntityBuffers[remoteValue]
	remote    map[sim.EntityID]*remoteInfo
	gone      map[sim.EntityID]sim.Tick
	joinTick  sim.Tick
	senderCfg input.SenderConfig
	eventCfg  input.EventSenderConfig
	partials  map[sim.Tick]*partial
	worldID   sim.WorldID
	joinReq   uint64
	joined    bool
	entity    sim.EntityID
	replica   *world.Replica
	deferDeps []world.RegionRevision
	depSince  time.Time
	timeReqs  map[uint64]time.Time
	timeSeq   uint64
	nextReq   uint64
	inputs    *tick.Every
	lastUpd   time.Time
	lastPres  time.Time
	updated   bool
	presented bool
	lastAck   sim.Tick
	resyncAt  time.Time
	results   []Result
	cmds      []input.Command[I]
	evs       []sim.Event
	stats     ClientStats
}

// NewClient returns a Client configured by cfg.
func NewClient[S any, I any](cfg ClientConfig[S, I]) (*Client[S, I], error) {
	if cfg.Simulation == nil || cfg.StateCodec == nil || cfg.InputCodec == nil {
		return nil, fmt.Errorf("netcode: Simulation, StateCodec and InputCodec are required")
	}
	if cfg.StateOps.Error == nil && cfg.StateOps.Equal == nil {
		return nil, fmt.Errorf("netcode: StateOps.Error or StateOps.Equal is required to detect mispredictions")
	}
	if cfg.TickRate <= 0 {
		cfg.TickRate = 60
	}
	if cfg.InputRate <= 0 {
		cfg.InputRate = 30
	}
	if cfg.SnapshotRate <= 0 {
		cfg.SnapshotRate = 20
	}
	if cfg.PlayerType.ID == 0 {
		cfg.PlayerType = replication.Type{ID: 1, Name: "player", Mode: replication.ModePredictedOwner, Delta: replication.ByteDelta{}}
	}
	if cfg.HistoryCapacity <= 0 {
		cfg.HistoryCapacity = 256
	}
	if cfg.MaxDeferrals <= 0 {
		cfg.MaxDeferrals = 12
	}
	if cfg.MaxDeferTicks <= 0 {
		cfg.MaxDeferTicks = 60
	}
	if cfg.DependencyTimeout <= 0 {
		cfg.DependencyTimeout = 500 * time.Millisecond
	}
	if cfg.EventExpire == 0 {
		cfg.EventExpire = 30
	}
	if cfg.InboxSize <= 0 {
		cfg.InboxSize = 4096
	}
	if cfg.Clock == nil {
		cfg.Clock = clock.Real()
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	c := &Client[S, I]{
		cfg:      cfg,
		clk:      cfg.Clock,
		log:      cfg.Logger,
		codec:    protocol.NewCodec(nil, cfg.Limits),
		reg:      replication.NewRegistry(),
		rtypes:   map[sim.EntityTypeID]RemoteType{},
		inbox:    make(chan clientInbound, cfg.InboxSize),
		remote:   map[sim.EntityID]*remoteInfo{},
		gone:     map[sim.EntityID]sim.Tick{},
		partials: map[sim.Tick]*partial{},
		evByTick: map[sim.Tick][]sim.Event{},
		timeReqs: map[uint64]time.Time{},
		receiver: replication.NewReceiver(64),
	}
	if err := c.reg.Register(cfg.PlayerType); err != nil {
		return nil, err
	}
	for _, rt := range cfg.RemoteTypes {
		if err := c.reg.Register(rt.Type); err != nil {
			return nil, err
		}
		c.rtypes[rt.Type.ID] = rt
	}
	c.start = c.clk.Now()
	ts := cfg.TimeSync
	if ts.TickRate <= 0 {
		ts.TickRate = cfg.TickRate
	}
	c.est = timesync.NewEstimator(ts)
	pc := cfg.Prediction
	if pc.InputSendInterval <= 0 {
		pc.InputSendInterval = time.Duration(float64(time.Second) / cfg.InputRate)
	}
	c.pclock = timesync.NewPredictionClock(c.est, pc)
	ic := cfg.Interpolation
	if ic.SnapshotRate <= 0 {
		ic.SnapshotRate = cfg.SnapshotRate
	}
	c.iclock = timesync.NewInterpolationClock(c.est, ic)
	rc := cfg.Redundancy
	if rc.TicksPerPacket <= 0 {
		rc.TicksPerPacket = int(cfg.TickRate/cfg.InputRate + 0.5)
	}
	c.senderCfg = rc
	c.eventCfg = input.EventSenderConfig{DefaultExpire: cfg.EventExpire, OnStatus: cfg.OnEventStatus}
	c.sender = input.NewSender[I](c.senderCfg)
	c.events = input.NewEventSender(c.eventCfg)
	c.inputs = tick.NewEvery(cfg.InputRate, 1)
	c.corrector = smoothing.New[mathx.Vec3](smoothing.Vec3Space{}, cfg.Smoothing)
	c.remotes = interp.NewEntityBuffers(interp.Config[remoteValue]{
		TickRate:         cfg.TickRate,
		Interpolate:      c.interpolate,
		Underrun:         cfg.Underrun,
		Extrapolate:      c.extrapolator(),
		MaxExtrapolation: cfg.MaxExtrapolation,
	}, 4096)
	return c, nil
}

// interpolate blends two remote values using their type's interpolator.
func (c *Client[S, I]) interpolate(a, b remoteValue, alpha float64) remoteValue {
	if a.typ == b.typ {
		if a.typ == c.cfg.PlayerType.ID && c.cfg.Interpolate != nil {
			as, aok := a.v.(S)
			bs, bok := b.v.(S)
			if aok && bok {
				return remoteValue{typ: a.typ, v: c.cfg.Interpolate(as, bs, alpha)}
			}
		}
		if rt, ok := c.rtypes[a.typ]; ok && rt.Interpolate != nil {
			return remoteValue{typ: a.typ, v: rt.Interpolate(a.v, b.v, alpha)}
		}
	}
	if alpha < 1 {
		return a
	}
	return b
}

// extrapolator adapts the player extrapolator to remote values.
func (c *Client[S, I]) extrapolator() interp.Extrapolator[remoteValue] {
	if c.cfg.Extrapolate == nil {
		return nil
	}
	var scratch []interp.Snapshot[S]
	return func(h []interp.Snapshot[remoteValue], ahead, dt float64) remoteValue {
		last := h[len(h)-1].Value
		if last.typ != c.cfg.PlayerType.ID {
			return last
		}
		scratch = scratch[:0]
		for _, s := range h {
			if v, ok := s.Value.v.(S); ok {
				scratch = append(scratch, interp.Snapshot[S]{Tick: s.Tick, Value: v, Flags: s.Flags})
			}
		}
		if len(scratch) == 0 {
			return last
		}
		return remoteValue{typ: last.typ, v: c.cfg.Extrapolate(scratch, ahead, dt)}
	}
}

// Attach connects the client to link. It is safe for concurrent use.
func (c *Client[S, I]) Attach(link Link) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.link = link
}

// Detach disconnects the client from its link.
func (c *Client[S, I]) Detach() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.link = nil
}

// Deliver hands a decoded inbound message to the client. It returns
// ErrDropped when the inbox is full. It is safe for concurrent use.
func (c *Client[S, I]) Deliver(m protocol.Message, ch protocol.Channel) error {
	select {
	case c.inbox <- clientInbound{msg: m, at: c.clk.Now()}:
		return nil
	default:
		c.mu.Lock()
		c.dropped++
		c.mu.Unlock()
		return ErrDropped
	}
}

// send transmits m on ch; the caller holds c.mu.
func (c *Client[S, I]) send(m protocol.Message, ch protocol.Channel) error {
	if c.link == nil {
		return fmt.Errorf("netcode: client not attached")
	}
	return c.link.Send(m, ch)
}

// JoinWorld requests to join world id. The result arrives asynchronously;
// Joined reports success.
func (c *Client[S, I]) JoinWorld(id sim.WorldID) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.joinReq++
	return c.send(&protocol.WorldJoin{RequestID: c.joinReq, WorldID: uint32(id)}, protocol.ChannelReliable)
}

// JoinWorldName sends a named join and returns its request ID and send error.
func (c *Client[S, I]) JoinWorldName(name string) (uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.joinReq++
	return c.joinReq, c.send(&protocol.WorldJoin{RequestID: c.joinReq, Name: name}, protocol.ChannelReliable)
}

// LeaveWorld leaves the current world.
func (c *Client[S, I]) LeaveWorld() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.joined {
		return nil
	}
	err := c.send(&protocol.WorldLeave{WorldID: uint32(c.worldID)}, protocol.ChannelReliable)
	c.resetWorld()
	return err
}

// Joined reports the joined world and the local player entity.
func (c *Client[S, I]) Joined() (sim.WorldID, sim.EntityID, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.worldID, c.entity, c.joined
}

// SubmitInput sets the continuous input used for every following predicted tick.
func (c *Client[S, I]) SubmitInput(in I) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.current = in
}

// SubmitEvent schedules a one-shot event for the next predicted tick and
// returns its id. It returns an error before the local player spawned or
// when too many events are pending.
func (c *Client[S, I]) SubmitEvent(kind uint16, data []byte) (sim.EventID, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pred == nil {
		return 0, fmt.Errorf("netcode: local player not spawned")
	}
	t := c.pred.Tick() + 1
	exp := t + c.cfg.EventExpire
	id, err := c.events.Submit(kind, t, exp, data)
	if err != nil {
		return 0, err
	}
	c.evByTick[t] = append(c.evByTick[t], sim.Event{ID: id, Kind: kind, Tick: t, Expire: exp, Data: append([]byte(nil), data...)})
	return id, nil
}

// Interact sends an interaction request and returns its request id.
func (c *Client[S, I]) Interact(kind string, data []byte) (uint64, error) {
	return c.request(false, kind, data)
}

// Transact sends a transaction request and returns its transaction id.
func (c *Client[S, I]) Transact(kind string, data []byte) (uint64, error) {
	return c.request(true, kind, data)
}

// request sends an interaction or transaction.
func (c *Client[S, I]) request(txn bool, kind string, data []byte) (uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.joined {
		return 0, fmt.Errorf("netcode: not in a world")
	}
	c.nextReq++
	var t sim.Tick
	if c.pred != nil {
		t = c.pred.Tick()
	}
	var m protocol.Message = &protocol.InteractionRequest{RequestID: c.nextReq, WorldID: uint32(c.worldID), Tick: uint64(t), Kind: kind, Data: data}
	if txn {
		m = &protocol.TransactionRequest{TransactionID: c.nextReq, WorldID: uint32(c.worldID), Tick: uint64(t), Kind: kind, Data: data}
	}
	return c.nextReq, c.send(m, protocol.ChannelReliable)
}

// Resend re-sends interaction request id with the same payload, for example
// after a reconnect; the server answers duplicates with the original result.
func (c *Client[S, I]) Resend(id uint64, kind string, data []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.send(&protocol.InteractionRequest{RequestID: id, WorldID: uint32(c.worldID), Kind: kind, Data: data}, protocol.ChannelReliable)
}

// ResendTransaction re-sends transaction id with the same payload; the
// server answers duplicates with the original result.
func (c *Client[S, I]) ResendTransaction(id uint64, kind string, data []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.send(&protocol.TransactionRequest{TransactionID: id, WorldID: uint32(c.worldID), Kind: kind, Data: data}, protocol.ChannelReliable)
}

// Results returns and clears the interaction and transaction results
// received since the previous call.
func (c *Client[S, I]) Results() []Result {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.results
	c.results = nil
	return out
}

// Replica returns the client's world replica, or nil when not in a world.
// It must only be used from the goroutine calling Update.
func (c *Client[S, I]) Replica() *world.Replica {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.replica
}

// Update processes received messages, synchronises time, advances local
// prediction, transmits inputs and recovers missing world state. Call it
// once per game frame.
func (c *Client[S, I]) Update() {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clk.Now()
	var elapsed time.Duration
	if c.updated {
		elapsed = now.Sub(c.lastUpd)
	}
	c.updated, c.lastUpd = true, now
	c.drain()
	c.timeSync(now)
	c.advancePrediction(now)
	if c.inputs.Advance(elapsed) > 0 {
		c.sendInputs()
	}
	c.retryDeferred(now)
	c.requestResyncs()
}

// drain handles every queued inbound message.
func (c *Client[S, I]) drain() {
	n := len(c.inbox)
	for i := 0; i < n; i++ {
		in := <-c.inbox
		c.handle(in.msg, in.at)
	}
}

// handle applies one inbound message.
func (c *Client[S, I]) handle(m protocol.Message, at time.Time) {
	switch msg := m.(type) {
	case *protocol.TimeSyncResponse:
		sent, ok := c.timeReqs[msg.RequestID]
		if !ok {
			return
		}
		delete(c.timeReqs, msg.RequestID)
		st := float64(msg.ServerTick) + float64(msg.TickFraction)/65536
		_ = c.est.AddSample(timesync.Sample{ClientSend: sent, ClientReceive: at, ServerReceive: st, ServerSend: st})
	case *protocol.TickConfiguration:
		if float64(msg.SimulationRateHz) != c.cfg.TickRate {
			c.log.Warn("netcode: server tick rate differs from client", "server", msg.SimulationRateHz, "client", c.cfg.TickRate)
		}
	case *protocol.WorldJoinAccept:
		c.resetWorld()
		c.joined = true
		c.worldID = sim.WorldID(msg.WorldID)
		c.entity = sim.EntityID(msg.PlayerEntityID)
		c.joinTick = sim.Tick(msg.ServerTick)
		if c.cfg.RegionFactory != nil {
			c.replica, _ = world.NewReplica(world.ReplicaConfig{World: c.worldID, Factory: c.cfg.RegionFactory, Partition: c.cfg.Partition})
		}
		if c.cfg.OnWorldJoinAccept != nil {
			c.cfg.OnWorldJoinAccept(*msg)
		}
	case *protocol.WorldJoinReject:
		if c.cfg.OnWorldJoinReject != nil {
			c.cfg.OnWorldJoinReject(*msg)
		}
		c.log.Warn("netcode: world join rejected", "world", msg.WorldID, "reason", msg.Message)
	case *protocol.EntitySpawn:
		c.onSpawn(msg)
	case *protocol.EntityDespawn:
		c.onDespawn(sim.EntityID(msg.EntityID), sim.Tick(msg.Tick))
	case *protocol.EntitySnapshot:
		if sim.WorldID(msg.WorldID) == c.worldID {
			c.applyState(sim.EntityID(msg.EntityID), sim.EntityTypeID(msg.TypeID), msg.Flags.Has(protocol.EntryTeleport), sim.Tick(msg.Tick), msg.State, nil, at)
		}
	case *protocol.WorldSnapshot:
		c.onSnapshot(msg, at)
	case *protocol.InputAcknowledgment:
		c.sender.Ack(sim.Tick(msg.HighestContiguousTick))
		for _, e := range msg.Events {
			c.events.Ack(input.EventResult{ID: sim.EventID(e.EventID), Status: localEventStatus(e.Status), Tick: sim.Tick(e.Tick)})
		}
		c.events.Expire(sim.Tick(msg.ServerTick))
		c.pclock.ReportCommandSlack(float64(msg.BufferAhead))
	case *protocol.RegionSnapshot:
		if c.replica != nil && sim.WorldID(msg.WorldID) == c.worldID {
			_ = c.replica.ApplySnapshot(sim.RegionID(msg.RegionID), msg.Revision, sim.Tick(msg.Tick), msg.Data)
		}
	case *protocol.RegionPatch:
		if c.replica != nil && sim.WorldID(msg.WorldID) == c.worldID {
			_, _ = c.replica.ApplyPatch(world.Patch{World: c.worldID, Region: sim.RegionID(msg.RegionID), Base: msg.BaseRevision, Revision: msg.NewRevision, Tick: sim.Tick(msg.Tick), Data: msg.Data})
		}
	case *protocol.RegionUnsubscribe:
		if c.replica != nil && sim.WorldID(msg.WorldID) == c.worldID {
			for _, r := range msg.Regions {
				c.replica.Unload(sim.RegionID(r))
			}
		}
	case *protocol.InteractionResult:
		c.pushResult(Result{RequestID: msg.RequestID, Status: msg.Status, Tick: sim.Tick(msg.CommittedTick), Reason: msg.Reason, Data: msg.Data})
	case *protocol.TransactionResult:
		c.pushResult(Result{Transaction: true, RequestID: msg.TransactionID, Status: msg.Status, Tick: sim.Tick(msg.CommittedTick), Reason: msg.Reason, Data: msg.Data})
	case *protocol.ErrorMessage:
		c.log.Warn("netcode: server error", "code", msg.Code, "message", msg.Message)
	}
}

// localEventStatus maps a protocol event status to the input package status.
func localEventStatus(s protocol.EventStatus) input.EventStatus {
	switch s {
	case protocol.EventExecuted:
		return input.EventExecuted
	case protocol.EventRejected:
		return input.EventRejected
	case protocol.EventExpired:
		return input.EventExpired
	case protocol.EventReceived, protocol.EventAccepted, protocol.EventDuplicate:
		return input.EventReceived
	}
	return input.EventPending
}

// pushResult queues r and invokes OnResult.
func (c *Client[S, I]) pushResult(r Result) {
	if len(c.results) < 1024 {
		c.results = append(c.results, r)
	}
	if c.cfg.OnResult != nil {
		c.cfg.OnResult(r)
	}
}

// resetWorld clears all per-world state.
func (c *Client[S, I]) resetWorld() {
	c.joined = false
	c.worldID, c.entity = 0, 0
	c.pred = nil
	c.replica = nil
	c.remote = map[sim.EntityID]*remoteInfo{}
	c.gone = map[sim.EntityID]sim.Tick{}
	c.joinTick = 0
	c.partials = map[sim.Tick]*partial{}
	c.evByTick = map[sim.Tick][]sim.Event{}
	c.sender = input.NewSender[I](c.senderCfg)
	c.events = input.NewEventSender(c.eventCfg)
	c.receiver.Reset()
	for _, id := range c.remoteIDs() {
		c.remotes.Remove(id)
	}
	c.lastAck = 0
}

// remoteIDs returns every entity id held in the interpolation buffers.
func (c *Client[S, I]) remoteIDs() []sim.EntityID {
	var ids []sim.EntityID
	c.remotes.SampleAll(0, func(id sim.EntityID, _ remoteValue, _ interp.SampleInfo) { ids = append(ids, id) })
	return ids
}

// decode decodes an entity state of type typ.
func (c *Client[S, I]) decode(typ sim.EntityTypeID, data []byte) (any, error) {
	if typ == c.cfg.PlayerType.ID {
		return c.cfg.StateCodec.Decode(data)
	}
	rt, ok := c.rtypes[typ]
	if !ok {
		return nil, fmt.Errorf("netcode: unknown entity type %d", typ)
	}
	if rt.Decode == nil {
		return append([]byte(nil), data...), nil
	}
	return rt.Decode(data)
}

// onSpawn registers a spawned entity.
func (c *Client[S, I]) onSpawn(m *protocol.EntitySpawn) {
	if !c.joined || sim.WorldID(m.WorldID) != c.worldID || sim.Tick(m.Tick) < c.joinTick {
		return
	}
	id := sim.EntityID(m.EntityID)
	typ := sim.EntityTypeID(m.TypeID)
	if g, ok := c.gone[id]; ok {
		if sim.Tick(m.Tick) < g {
			return
		}
		delete(c.gone, id)
	}
	if id == c.entity {
		if c.pred == nil {
			c.applyState(id, typ, true, sim.Tick(m.Tick), m.State, nil, c.clk.Now())
		}
		return
	}
	v, err := c.decode(typ, m.State)
	if err != nil {
		c.stats.MalformedPayloads++
		return
	}
	t, _ := c.reg.Type(typ)
	c.remote[id] = &remoteInfo{typ: typ, owner: sim.PlayerID(m.OwnerID), mode: t.Mode, tick: sim.Tick(m.Tick), value: v}
	if interpolated(t.Mode) {
		c.remotes.Add(id, interp.Snapshot[remoteValue]{Tick: sim.Tick(m.Tick), Value: remoteValue{typ: typ, v: v}, Flags: interp.FlagSpawn})
	}
}

// interpolated reports whether entities of mode are presented through the
// interpolation buffer.
func interpolated(m replication.SyncMode) bool {
	return m == replication.ModePredictedOwner || m == replication.ModeInterpolated
}

// onDespawn removes an entity and records a tombstone so snapshots sent
// before the despawn cannot resurrect it.
func (c *Client[S, I]) onDespawn(id sim.EntityID, t sim.Tick) {
	c.receiver.Drop(id)
	c.bury(id, t)
	if id == c.entity {
		c.pred = nil
		return
	}
	info := c.remote[id]
	delete(c.remote, id)
	if info != nil && interpolated(info.mode) {
		if b := c.remotes.Get(id); b != nil {
			if last, ok := b.Newest(); ok {
				if t <= last.Tick {
					t = last.Tick + 1
				}
				c.remotes.Add(id, interp.Snapshot[remoteValue]{Tick: t, Value: last.Value, Flags: interp.FlagDespawn})
				return
			}
		}
		c.remotes.Remove(id)
	}
}

// maxTombstones bounds remembered despawns.
const maxTombstones = 4096

// bury remembers that entity id despawned at tick t, evicting the oldest
// tombstones beyond maxTombstones.
func (c *Client[S, I]) bury(id sim.EntityID, t sim.Tick) {
	if old, ok := c.gone[id]; !ok || t > old {
		c.gone[id] = t
	}
	for len(c.gone) > maxTombstones {
		var oldID sim.EntityID
		oldTick := ^sim.Tick(0)
		for k, v := range c.gone {
			if v < oldTick {
				oldID, oldTick = k, v
			}
		}
		delete(c.gone, oldID)
	}
}

// onSnapshot assembles and applies a world snapshot datagram.
func (c *Client[S, I]) onSnapshot(m *protocol.WorldSnapshot, at time.Time) {
	if !c.joined || sim.WorldID(m.WorldID) != c.worldID || m.PartCount == 0 || m.PartIndex >= m.PartCount || sim.Tick(m.Tick) < c.joinTick {
		return
	}
	c.stats.SnapshotsReceived++
	t := sim.Tick(m.Tick)
	pa := c.partials[t]
	if pa == nil {
		if len(c.partials) >= 16 {
			oldest := t
			for k := range c.partials {
				if k < oldest {
					oldest = k
				}
			}
			if oldest == t {
				return
			}
			delete(c.partials, oldest)
		}
		pa = &partial{got: map[uint16]struct{}{}, count: m.PartCount}
		c.partials[t] = pa
		c.iclock.OnSnapshot(t, at)
	}
	if _, dup := pa.got[m.PartIndex]; dup || pa.count != m.PartCount {
		return
	}
	pa.got[m.PartIndex] = struct{}{}
	entries := make([]replication.Entry, len(m.Entries))
	teleport := make(map[sim.EntityID]bool, len(m.Entries))
	for i, e := range m.Entries {
		var f replication.EntryFlags
		if e.Flags.Has(protocol.EntryDelta) {
			f |= replication.EntryDelta
		}
		if e.Flags.Has(protocol.EntryTeleport) {
			f |= replication.EntryTeleport
			teleport[sim.EntityID(e.EntityID)] = true
		}
		entries[i] = replication.Entry{Entity: sim.EntityID(e.EntityID), Type: sim.EntityTypeID(e.TypeID), Flags: f, Data: e.State}
	}
	states, missing := c.receiver.Decode(t, sim.Tick(m.BaselineTick), entries, c.reg)
	if missing {
		pa.bad = true
		c.stats.MissingBaselines++
		if at.Sub(c.resyncAt) > 250*time.Millisecond {
			c.resyncAt = at
			_ = c.send(&protocol.StateResyncRequest{WorldID: m.WorldID, Reason: 1, LastKnownTick: uint64(c.lastAck)}, protocol.ChannelReliable)
		}
	}
	deps := make([]world.RegionRevision, len(m.RegionDeps))
	for i, d := range m.RegionDeps {
		deps[i] = world.RegionRevision{Region: sim.RegionID(d.Region), Revision: d.Revision}
	}
	for _, e := range entries {
		if data, ok := states[e.Entity]; ok {
			c.applyState(e.Entity, e.Type, teleport[e.Entity], t, data, deps, at)
		}
	}
	if len(pa.got) == int(pa.count) {
		delete(c.partials, t)
		if !pa.bad {
			c.stats.SnapshotsComplete++
			if t > c.lastAck {
				c.lastAck = t
			}
			_ = c.send(&protocol.SnapshotAcknowledgment{WorldID: m.WorldID, Tick: m.Tick}, protocol.ChannelUnreliable)
		}
	}
}

// applyState applies an authoritative entity state at tick t.
func (c *Client[S, I]) applyState(id sim.EntityID, typ sim.EntityTypeID, teleport bool, t sim.Tick, data []byte, deps []world.RegionRevision, at time.Time) {
	if id == c.entity && typ == c.cfg.PlayerType.ID {
		st, err := c.cfg.StateCodec.Decode(data)
		if err != nil {
			c.stats.MalformedPayloads++
			return
		}
		c.reconcile(t, st, teleport, deps, at)
		return
	}
	v, err := c.decode(typ, data)
	if err != nil {
		c.stats.MalformedPayloads++
		return
	}
	info := c.remote[id]
	if info == nil {
		if g, ok := c.gone[id]; ok && t <= g {
			return
		}
		ty, ok := c.reg.Type(typ)
		if !ok {
			return
		}
		info = &remoteInfo{typ: typ, mode: ty.Mode}
		c.remote[id] = info
	}
	if interpolated(info.mode) {
		var f interp.Flags
		if teleport {
			f = interp.FlagTeleport
		}
		c.remotes.Add(id, interp.Snapshot[remoteValue]{Tick: t, Value: remoteValue{typ: typ, v: v}, Flags: f})
		return
	}
	if t >= info.tick {
		info.tick, info.value = t, v
	}
}

// newPredictor creates the local predictor at tick t with state st.
func (c *Client[S, I]) newPredictor(t sim.Tick, st S) {
	cfg := prediction.Config[S, I]{
		Sim:              c.cfg.Simulation,
		Ops:              c.cfg.StateOps,
		DT:               1 / c.cfg.TickRate,
		HistoryCapacity:  c.cfg.HistoryCapacity,
		Tolerance:        c.cfg.Tolerance,
		MaxRollbackTicks: c.cfg.MaxRollbackTicks,
		MaxDeferrals:     c.cfg.MaxDeferrals,
		MaxDeferTicks:    c.cfg.MaxDeferTicks,
		Entity:           c.entity,
		World:            c.worldID,
		OnEffect:         c.cfg.OnEffect,
	}
	if c.replica != nil {
		cfg.Timeline = c.replica
		rep := c.replica
		cfg.WorldView = func(sim.Tick) any { return rep.View() }
	}
	p, err := prediction.New(cfg, t, st)
	if err != nil {
		c.log.Error("netcode: predictor creation failed", "err", err)
		return
	}
	c.pred = p
	c.prevState = st
	c.corrector.Teleport()
}

// reconcile feeds an authoritative local player state to the predictor.
func (c *Client[S, I]) reconcile(t sim.Tick, st S, teleport bool, deps []world.RegionRevision, at time.Time) {
	if c.pred == nil {
		c.newPredictor(t, st)
		return
	}
	if c.replica != nil {
		c.replica.SetReplayScope(deps)
	}
	res := c.pred.Reconcile(t, st)
	if res.Outcome == prediction.Deferred {
		c.deferDeps = deps
		if c.depSince.IsZero() {
			c.depSince = at
		}
	} else if res.Outcome != prediction.Stale {
		c.depSince = time.Time{}
		c.deferDeps = nil
	}
	c.afterReconcile(res, teleport)
}

// afterReconcile updates smoothing, pruning and callbacks after a reconciliation.
func (c *Client[S, I]) afterReconcile(res prediction.Result[S], teleport bool) {
	switch res.Outcome {
	case prediction.Match:
		if c.replica != nil {
			c.replica.Prune(c.pred.LastReconciled())
		}
	case prediction.Corrected, prediction.HardResync, prediction.FastForward:
		if c.replica != nil {
			c.replica.Prune(c.pred.LastReconciled())
		}
		var mag float64
		if c.cfg.Position != nil {
			before, after := c.cfg.Position(res.Previous), c.cfg.Position(res.Current)
			mag = after.Sub(before).Length()
			if teleport {
				c.corrector.Teleport()
			} else {
				c.corrector.CorrectSim(before, after)
			}
		}
		c.prevState = res.Current
		if c.cfg.OnCorrection != nil {
			c.cfg.OnCorrection(Correction{Outcome: res.Outcome, AuthTick: res.AuthTick, Tick: res.Tick, Error: res.Error, ReplayedTicks: res.ReplayedTicks, Magnitude: mag})
		}
	}
}

// retryDeferred retries a deferred reconciliation once its region
// dependencies are satisfied, and requests region resynchronisation when
// they stay unsatisfied for longer than DependencyTimeout.
func (c *Client[S, I]) retryDeferred(now time.Time) {
	if c.pred == nil || !c.pred.HasDeferred() || c.replica == nil {
		return
	}
	if c.replica.Satisfies(c.deferDeps) {
		c.replica.SetReplayScope(c.deferDeps)
		if res, ok := c.pred.RetryDeferred(); ok {
			if res.Outcome != prediction.Deferred {
				c.depSince = time.Time{}
			}
			c.afterReconcile(res, false)
		}
		return
	}
	if !c.depSince.IsZero() && now.Sub(c.depSince) > c.cfg.DependencyTimeout {
		for _, d := range c.replica.Missing(c.deferDeps) {
			c.replica.RequestResync(d.Region)
		}
		c.depSince = now
	}
}

// requestResyncs sends region resynchronisation requests for detected gaps.
func (c *Client[S, I]) requestResyncs() {
	if c.replica == nil {
		return
	}
	for _, r := range c.replica.ResyncNeeded() {
		if c.send(&protocol.RegionResyncRequest{WorldID: uint32(c.worldID), RegionID: uint64(r.Region), HaveRevision: r.Revision}, protocol.ChannelReliable) == nil {
			c.replica.MarkResyncRequested(r.Region)
		}
	}
}

// timeSync sends a time synchronisation request when due.
func (c *Client[S, I]) timeSync(now time.Time) {
	if c.link == nil || !c.est.RequestDue(now) {
		return
	}
	for k, sent := range c.timeReqs {
		if now.Sub(sent) > 5*time.Second {
			delete(c.timeReqs, k)
		}
	}
	if len(c.timeReqs) >= 64 {
		return
	}
	c.timeSeq++
	c.timeReqs[c.timeSeq] = now
	c.est.RequestSent(now)
	_ = c.send(&protocol.TimeSyncRequest{RequestID: c.timeSeq, ClientSendTimeNs: now.Sub(c.start).Nanoseconds()}, protocol.ChannelUnreliable)
}

// advancePrediction predicts every tick up to the prediction clock target.
func (c *Client[S, I]) advancePrediction(now time.Time) {
	if !c.est.Synced() {
		return
	}
	fr := c.pclock.Advance(now)
	c.alpha = fr.Alpha
	if c.pred == nil || fr.Ticks == 0 {
		return
	}
	cur := c.pred.Tick()
	if fr.Tick <= cur {
		return
	}
	if int(fr.Tick-cur) > c.cfg.HistoryCapacity/2 {
		c.pred.Reset(fr.Tick-1, c.pred.State())
		cur = fr.Tick - 1
	}
	for t := cur + 1; t <= fr.Tick; t++ {
		c.predictTick(t)
	}
}

// predictTick predicts tick t with the current input and due events.
func (c *Client[S, I]) predictTick(t sim.Tick) {
	c.evs = c.evs[:0]
	for et, list := range c.evByTick {
		if et <= t {
			c.evs = append(c.evs, list...)
			delete(c.evByTick, et)
		}
	}
	sort.Slice(c.evs, func(i, j int) bool { return c.evs[i].ID < c.evs[j].ID })
	c.prevState = c.pred.State()
	var evs []sim.Event
	if len(c.evs) > 0 {
		evs = append([]sim.Event(nil), c.evs...)
	}
	if _, _, err := c.pred.Predict(t, c.current, evs); err != nil {
		c.log.Error("netcode: prediction failed", "tick", t, "err", err)
		return
	}
	_ = c.sender.Record(t, c.current)
}

// sendInputs transmits redundant input commands, pending events and the
// latest snapshot acknowledgment.
func (c *Client[S, I]) sendInputs() {
	if c.link == nil || !c.joined {
		return
	}
	if sl, ok := c.link.(StatsLink); ok {
		c.sender.SetLoss(sl.LinkStats().Loss)
	}
	c.cmds = c.sender.Batch(c.cmds[:0])
	if len(c.cmds) > 0 {
		wire := make([]protocol.InputCommand, 0, len(c.cmds))
		for _, cmd := range c.cmds {
			b, err := c.cfg.InputCodec.Append(nil, cmd.Input)
			if err != nil {
				continue
			}
			wire = append(wire, protocol.InputCommand{Tick: uint64(cmd.Tick), Data: b})
		}
		msg := &protocol.InputCommands{LastSnapshotTick: uint64(c.lastAck), Commands: wire}
		for len(msg.Commands) > 1 && !c.fits(msg) {
			msg.Commands = msg.Commands[1:]
		}
		_ = c.send(msg, protocol.ChannelUnreliable)
	}
	evs := c.events.Batch(nil)
	if len(evs) > 0 {
		wire := make([]protocol.InputEvent, 0, len(evs))
		for _, e := range evs {
			wire = append(wire, protocol.InputEvent{EventID: uint64(e.ID), Kind: e.Kind, TargetTick: uint64(e.Tick), ExpireTick: uint64(e.Expire), Data: e.Data})
		}
		msg := &protocol.InputEvents{Events: wire}
		for len(msg.Events) > 1 && !c.fits(msg) {
			msg.Events = msg.Events[:len(msg.Events)-1]
		}
		_ = c.send(msg, protocol.ChannelUnreliable)
	}
	if c.lastAck > 0 {
		_ = c.send(&protocol.SnapshotAcknowledgment{WorldID: uint32(c.worldID), Tick: uint64(c.lastAck)}, protocol.ChannelUnreliable)
	}
}

// fits reports whether m encodes within the datagram limit including an auth tag.
func (c *Client[S, I]) fits(m protocol.Message) bool {
	_, err := c.codec.Encode(protocol.Header{}, m, protocol.ChannelUnreliable, fitsKey[:])
	return err == nil
}

// Presentation returns the render-ready state at the current time. It may
// be called at any frame rate; it advances the interpolation timeline and
// the visual smoothing.
func (c *Client[S, I]) Presentation() Presentation[S] {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clk.Now()
	if c.presented {
		c.corrector.Update(now.Sub(c.lastPres))
	}
	c.presented, c.lastPres = true, now
	var out Presentation[S]
	if c.est.Synced() {
		out.InterpolationTick = c.iclock.Advance(now)
	}
	if c.pred != nil {
		st := c.pred.State()
		lp := &LocalPresentation[S]{Entity: c.entity, Tick: c.pred.Tick(), State: st, Previous: c.prevState, Alpha: c.alpha}
		if c.cfg.Position != nil {
			lp.Position = c.corrector.Present(c.cfg.Position(st))
			lp.Offset = c.corrector.Offset()
		}
		out.Local = lp
	}
	before := c.remotes.Stats().Underruns
	c.remotes.SampleAll(out.InterpolationTick, func(id sim.EntityID, v remoteValue, info interp.SampleInfo) {
		if !info.Valid || !info.Visible {
			return
		}
		var owner sim.PlayerID
		if r := c.remote[id]; r != nil {
			owner = r.owner
		}
		out.Remote = append(out.Remote, RemoteEntity{ID: id, Type: v.typ, Owner: owner, Value: v.v, Interpolated: true, Info: info})
	})
	if c.remotes.Stats().Underruns > before {
		c.iclock.ReportUnderrun()
	}
	for id, r := range c.remote {
		if !interpolated(r.mode) && r.value != nil {
			out.Remote = append(out.Remote, RemoteEntity{ID: id, Type: r.typ, Owner: r.owner, Value: r.value, Tick: r.tick})
		}
	}
	sort.Slice(out.Remote, func(i, j int) bool { return out.Remote[i].ID < out.Remote[j].ID })
	return out
}

// Stats returns a snapshot of the client counters.
func (c *Client[S, I]) Stats() ClientStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.stats
	if sl, ok := c.link.(StatsLink); ok {
		s.Link = sl.LinkStats()
	}
	now := c.clk.Now()
	s.Synced = c.est.Synced()
	s.RTT = c.est.RTT()
	s.OneWay = c.est.OneWay()
	s.Jitter = c.est.RTTVar()
	if s.Synced {
		s.EstimatedServerTick = c.est.ServerTick(now)
	}
	s.PredictionLead = c.pclock.Lead()
	s.InterpolationTick = c.iclock.Tick()
	s.InterpolationDelay = c.iclock.Delay()
	s.PlaybackRate = c.iclock.PlaybackRate()
	s.InputBuffer = int(c.sender.Newest() - c.sender.Acked())
	s.InputRedundancy = c.sender.Window()
	s.PendingEvents = c.events.Pending()
	if c.pred != nil {
		s.PredictedTick = c.pred.Tick()
		s.Prediction = c.pred.Stats()
	}
	s.Smoothing = c.corrector.Stats()
	s.Interpolation = c.remotes.Stats()
	s.SnapshotBuffer = s.Interpolation.Buffered
	if c.replica != nil {
		s.World = c.replica.Stats()
	}
	s.InboxDropped = c.dropped
	return s
}
