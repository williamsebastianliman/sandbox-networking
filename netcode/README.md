# sandbox-netcode

`sandbox-netcode` is a multiplayer netcode framework for authoritative games,
built on [sandbox-protocol](../protocol/README.md). It uses only the Go
standard library.

You write the game rules once, as a deterministic simulation. The framework
runs that simulation on the server as the authority and on each client for
prediction, and takes care of the networking around it: clock
synchronisation, input delivery, reconciliation, interpolation of remote
entities, delta replication, interest management, streamed world regions, and
idempotent interactions.

## Features

* **Authoritative server** with a fixed-timestep loop (60 Hz default), bounded
  catch-up, per-player input buffers, and 20 Hz snapshots.
* **Client-side prediction** with automatic reconciliation: compare with the
  authoritative state for the same tick, roll back, replay the stored inputs.
  Replay is marked (`PhaseReplay`) and its side effects are suppressed.
* **Adaptive timing**: RTT, jitter and clock-drift estimation; a prediction lead
  that follows latency and server feedback; an interpolation delay that follows
  snapshot jitter and loss.
* **Redundant input**: each datagram carries every unacknowledged command in a
  window, so isolated packet loss costs nothing.
* **One-shot events** (jump, attack) that execute exactly once, with a status
  ladder: received, then executed, rejected or expired.
* **Snapshot interpolation** of remote entities with extrapolation limits,
  underrun recovery, and teleport, spawn and despawn handling.
* **Visual smoothing** of reconciliation corrections, kept separate from
  simulation state.
* **Delta replication** against baselines the client acknowledged, multi-part
  snapshots inside the 1200-byte datagram budget, and automatic recovery when a
  baseline is missing.
* **Mutable worlds**: game-defined regions with revisions and patches,
  streamed by area of interest, with world-aware reconciliation that replays
  against historical world state.
* **Area-of-interest management**: radius, region, or disabled, with
  hysteresis, limits, and a custom relevancy callback.
* **Idempotent, atomic interactions** and transactions with permissions,
  backed by a transactional store (memory or write-ahead-log file).
* **Deterministic test harness** (`nettest`) that runs a server and clients over
  a simulated lossy network on a virtual clock.

## Install

```
go get github.com/williamsebastianliman/sandbox-networking@latest
```

Go 1.23 or later. `netcode` lives in the `sandbox-networking` module next to
[protocol](../protocol/README.md), its only dependency. The tag is not
published yet; see the
[repository README](../README.md#using-the-library-in-your-own-project) for
local development before publication.

## Concepts

You provide:

* a state type `S` (the replicated state of one player entity) and an input
  type `I` (the continuous input for one tick), each with a `sim.Codec`;
* a deterministic `sim.Simulation[S, I]`, shared by server and client;
* optionally: worlds made of regions, extra entity types, interaction handlers.

The simulation contract is

```
State[N] = Step(State[N-1], Input[N], Events[N])
```

where `N` is a tick number. The first simulated tick is 1. A snapshot for tick
`N` describes `State[N]`. The same `Step` must produce the same result on the
server and on the client, given the same state, input, events, and world view.

```
   client (predicts)                                   server (authority)
 +-----------------------+   input commands (UDP)  +--------------------------+
 | Simulation.Step       | ----------------------> | per-player input buffer  |
 | Predictor + history   |   events, interactions  | Simulation.Step          |
 | reconcile on snapshot | <---------------------- | interest + delta snapshot|
 | interpolate remotes   |   snapshots (UDP),      | world regions, patches   |
 | smooth corrections    |   patches (TCP)         | interaction processor    |
 +-----------------------+                         +--------------------------+
```

## Quick start

The example below is a minimal end-to-end game: players walk along a line.
Every snippet compiles against the API described here. For a complete game with
collision, a mutable world and interactions, read
[`examples/platformer`](examples/platformer/platformer.go) and the two programs
that use it.

### 1. Shared game package

State, input, codecs and the simulation are used by both sides.

```go
package game

import (
	"encoding/binary"
	"errors"
	"math"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
)

type State struct{ X float64 }

type Input struct{ Move int8 }

const (
	Speed     = 5.0
	EventHome = uint16(1)
)

type Simulation struct{}

func (Simulation) Step(ctx *sim.Context, s State, in Input, events []sim.Event) State {
	for _, ev := range events {
		if ev.Kind == EventHome {
			s.X = 0
		}
	}
	s.X += float64(in.Move) * Speed * ctx.DT
	return s
}

var StateCodec = sim.CodecFuncs[State]{
	AppendFunc: func(dst []byte, s State) ([]byte, error) {
		return binary.BigEndian.AppendUint64(dst, math.Float64bits(s.X)), nil
	},
	DecodeFunc: func(b []byte) (State, error) {
		if len(b) != 8 {
			return State{}, errors.New("game: bad state")
		}
		x := math.Float64frombits(binary.BigEndian.Uint64(b))
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return State{}, errors.New("game: non-finite state")
		}
		return State{X: x}, nil
	},
}

var InputCodec = sim.CodecFuncs[Input]{
	AppendFunc: func(dst []byte, in Input) ([]byte, error) { return append(dst, byte(in.Move)), nil },
	DecodeFunc: func(b []byte) (Input, error) {
		if len(b) != 1 || int8(b[0]) < -1 || int8(b[0]) > 1 {
			return Input{}, errors.New("game: bad input")
		}
		return Input{Move: int8(b[0])}, nil
	},
}

func Error(a, b State) float64 { return math.Abs(a.X - b.X) }
```

`Decode` receives untrusted bytes from the network: validate length and range,
as above. The simulation must not mutate memory shared with its `state`
argument and must not read wall-clock time or global random state.

### 2. Server

```go
package main

import (
	"context"
	"log"
	"os"
	"os/signal"

	netcode "github.com/williamsebastianliman/sandbox-networking/netcode"
	"github.com/williamsebastianliman/sandbox-networking/netcode/interaction"
	"github.com/williamsebastianliman/sandbox-networking/netcode/interest"
	"github.com/williamsebastianliman/sandbox-networking/netcode/replication"
	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/netcode/world"
	"github.com/williamsebastianliman/sandbox-networking/protocol/session"

	"example.com/mygame/game"
)

const crateType sim.EntityTypeID = 10

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	srv, err := netcode.NewServer(netcode.ServerConfig[game.State, game.Input]{
		Simulation: game.Simulation{},
		StateCodec: game.StateCodec,
		InputCodec: game.InputCodec,
		NewPlayer:  func(p sim.PlayerID, w sim.WorldID) game.State { return game.State{} },
		Position:   func(s game.State) world.Point { return world.Point{X: s.X} },
		Interest:   interest.Config{Mode: interest.ModeRadius, Radius: 100, Hysteresis: 10},
		OnTick: func(tc *netcode.TickContext) {
			if tc.Tick() == 1 {
				_, _ = tc.SpawnEntity(crateType, 1, 0, []byte("crate"))
			}
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	lobby, err := world.New(world.Config{ID: 1, Name: "lobby"})
	if err != nil {
		log.Fatal(err)
	}
	if err := srv.RegisterWorld(lobby); err != nil {
		log.Fatal(err)
	}
	if err := srv.RegisterEntityType(netcode.EntityType{
		Type:     replication.Type{ID: crateType, Name: "crate", Mode: replication.ModeOnChange},
		Position: func([]byte) world.Point { return world.Point{X: 10} },
	}); err != nil {
		log.Fatal(err)
	}
	if err := srv.RegisterInteraction("greet", interaction.HandlerFunc(
		func(c *interaction.Context) ([]byte, error) { return []byte("hello"), nil },
	), nil); err != nil {
		log.Fatal(err)
	}

	ln, err := srv.Listen(ctx, session.ServerConfig{ListenAddr: "127.0.0.1:7000", PacketAddr: "127.0.0.1:7001"})
	if err != nil {
		log.Fatal(err)
	}
	<-ctx.Done()
	if err := ln.Close(context.Background()); err != nil {
		log.Print(err)
	}
}
```

Registration (`RegisterWorld`, `RegisterEntityType`, `RegisterInteraction`,
`RegisterTransaction`) must happen before the first `Step` or `Run`;
afterwards these methods return an error. `Listen` attaches every session as a
player (the `PlayerID` is the session id), runs the simulation loop in real
time, and returns a `*Listener`. Without `Listen`, drive the server yourself:
call `Step()` from one goroutine, feed it with `Deliver`, and connect players
with `Attach`.

### 3. Client

```go
package main

import (
	"context"
	"log"
	"time"

	netcode "github.com/williamsebastianliman/sandbox-networking/netcode"
	"github.com/williamsebastianliman/sandbox-networking/netcode/mathx"
	"github.com/williamsebastianliman/sandbox-networking/netcode/replication"
	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/protocol/session"

	"example.com/mygame/game"
)

const crateType sim.EntityTypeID = 10

func main() {
	ctx := context.Background()
	cl, err := netcode.NewClient(netcode.ClientConfig[game.State, game.Input]{
		Simulation:  game.Simulation{},
		StateCodec:  game.StateCodec,
		InputCodec:  game.InputCodec,
		StateOps:    sim.StateOps[game.State]{Error: game.Error},
		Tolerance:   1e-6,
		Position:    func(s game.State) mathx.Vec3 { return mathx.Vec3{X: s.X} },
		Interpolate: func(a, b game.State, t float64) game.State { return game.State{X: a.X + (b.X-a.X)*t} },
		RemoteTypes: []netcode.RemoteType{
			{Type: replication.Type{ID: crateType, Name: "crate", Mode: replication.ModeOnChange}},
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	conn, err := cl.Dial(ctx, session.ClientConfig{ServerAddr: "127.0.0.1:7000", ClientName: "demo"})
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	if err := cl.JoinWorld(1); err != nil {
		log.Fatal(err)
	}

	frame := time.NewTicker(time.Second / 120)
	defer frame.Stop()
	for range frame.C {
		cl.SubmitInput(game.Input{Move: 1})
		cl.Update()
		render(cl.Presentation())
		for _, res := range cl.Results() {
			log.Printf("request %d: status %d, %q", res.RequestID, res.Status, res.Data)
		}
	}
}

func render(p netcode.Presentation[game.State]) {
	if p.Local != nil {
		drawPlayer(p.Local.Position.X)
	}
	for _, r := range p.Remote {
		switch v := r.Value.(type) {
		case game.State:
			drawPlayer(v.X)
		case []byte:
			drawCrate(string(v))
		}
	}
}

func drawPlayer(x float64) {}

func drawCrate(label string) {}
```

`drawPlayer` and `drawCrate` stand for your renderer. The remaining client
calls are one-liners:

```go
cl.SubmitEvent(game.EventHome, nil)
id, err := cl.Interact("greet", nil)
```

* `SubmitInput` sets the continuous input used for every following predicted
  tick. Call it whenever the player input changes.
* `SubmitEvent(kind, data)` schedules a one-shot event for the next predicted
  tick and returns its id.
* `Interact(kind, data)` and `Transact(kind, data)` send a request and return
  its id. The outcome arrives later through `Results()` or `OnResult`. A
  interaction can be re-sent with `Resend(id, kind, data)`; the server answers a
  duplicate with the original result and does not execute it twice.
  `ResendTransaction(id, kind, data)` does the same for transactions.
* `Update()` once per frame: drains the inbox, synchronises time, advances
  prediction, sends input, and starts recovery of missing world state.
* `Presentation()` returns the render-ready state at the current instant, at any
  frame rate: `Local` (predicted local player with smoothed `Position`),
  `InterpolationTick`, and `Remote` entities ordered by id.
  `netcode.RemoteState[S](entity)` extracts a remote player's state.
* `Stats()` returns RTT, jitter, prediction lead, interpolation delay,
  prediction and interpolation counters, and transport statistics.

Every non-player entity type the server can send must be declared in
`ClientConfig.RemoteTypes` with the same `replication.Type` as on the server.
Without a `Decode` function the value is the raw `[]byte` state.

### 4. Test it without sockets

`nettest` runs a server and clients over simulated links on a manual clock.
Server and clients must be created with the same `clock.Manual`.

```go
func TestPredictionConvergesUnderLoss(t *testing.T) {
	clk := clock.NewManual(time.Time{})
	srv, err := netcode.NewServer(netcode.ServerConfig[game.State, game.Input]{
		Simulation: game.Simulation{},
		StateCodec: game.StateCodec,
		InputCodec: game.InputCodec,
		Position:   func(s game.State) world.Point { return world.Point{X: s.X} },
		Interest:   interest.Config{Mode: interest.ModeRadius, Radius: 100},
		Clock:      clk,
	})
	if err != nil {
		t.Fatal(err)
	}
	lobby, _ := world.New(world.Config{ID: 1, Name: "lobby"})
	if err := srv.RegisterWorld(lobby); err != nil {
		t.Fatal(err)
	}
	cl, err := netcode.NewClient(netcode.ClientConfig[game.State, game.Input]{
		Simulation: game.Simulation{},
		StateCodec: game.StateCodec,
		InputCodec: game.InputCodec,
		StateOps:   sim.StateOps[game.State]{Error: game.Error},
		Tolerance:  1e-6,
		Position:   func(s game.State) mathx.Vec3 { return mathx.Vec3{X: s.X} },
		Clock:      clk,
	})
	if err != nil {
		t.Fatal(err)
	}
	h := nettest.New(nettest.Config{Seed: 1}, clk, srv)
	h.AddClient(1, cl, nettest.Symmetric(netsim.Conditions{Latency: 40 * time.Millisecond, Jitter: 10 * time.Millisecond, Loss: 0.05}))
	if err := cl.JoinWorld(1); err != nil {
		t.Fatal(err)
	}
	if !h.RunUntil(5*time.Second, func() bool { return cl.Stats().PredictedTick > 0 }) {
		t.Fatal("client did not start predicting")
	}
	cl.SubmitInput(game.Input{Move: 1})
	h.Run(2 * time.Second)
	cl.SubmitInput(game.Input{})
	h.Run(time.Second)

	auth, _ := srv.PlayerState(1)
	local := cl.Presentation().Local
	if d := game.Error(local.State, auth); d > 1e-6 {
		t.Fatalf("predicted %+v, authoritative %+v", local.State, auth)
	}
}
```

The test runs three simulated seconds in milliseconds of real time and is
reproducible for a given `Seed`.

## What you do not have to do

| Concern | Handled by the framework | You provide |
|---|---|---|
| Prediction lead (how far ahead of the server the client predicts) | `timesync.PredictionClock`: derived from one-way latency, jitter, input interval and a one-tick slack, plus server feedback; moved gradually | nothing |
| Input redundancy and loss recovery | `input.Sender` resends every unacknowledged command in a window (8 by default) in each packet; the server drops duplicates | `InputCodec` |
| Rollback and replay | `prediction.Predictor` keeps state and input history, compares with the snapshot for the same tick, rolls back and replays | a deterministic `Simulation`, `StateOps` |
| Interpolation buffers and factors | `interp.Buffer` per remote entity, fractional render tick, `alpha` between snapshots | optionally an `Interpolate` function |
| Adaptive interpolation delay | `timesync.InterpolationClock`: snapshot age, jitter, measured loss, underrun feedback | nothing |
| Extrapolation and underrun recovery | Capped extrapolation, freeze, blend back to interpolation | optionally an `Extrapolate` function |
| Visual smoothing of corrections | `smoothing.Corrector` keeps a decaying offset outside the simulation | a `Position` function |
| Clock synchronisation | NTP-style offset and drift fit filtered by minimum RTT | nothing |
| Interest and visibility | `interest.Manager` computes visible entities and regions per player; spawn and despawn are sent on transitions | `Position` functions and an `interest.Config` |
| Region subscription and streaming | Regions near each player are sent as snapshots, then patches; unsubscribed when out of range | `Region`, `RegionFactory`, `Partitioner` |
| Delta compression and baselines | Deltas only against snapshots the client acknowledged; full-state recovery on a missing baseline | optionally a `DeltaCodec` |
| Datagram size budget | Snapshots are split into parts under 1200 bytes; oversized entities use the reliable channel | nothing |
| Exactly-once one-shot events | Ids, redundancy, server-side duplicate suppression, status acknowledgments | the event semantics inside `Step` |
| Idempotent interactions | Request ids, stored results, atomic store transaction, patches broadcast after commit | handlers and permissions |
| Missing input | Repeat-last, neutral or custom fallback, timeouts, disconnect handling | an `InputPolicy` if the default does not fit |
| Reconnection | Sessions resume; the server resends state and the client restarts prediction | nothing |

## Threading model

The cores are sans-IO: network goroutines only decode messages and put them
into bounded inboxes. Simulation state is owned by one goroutine.

```
 network goroutines                         simulation goroutine
 session reader  --Server.Deliver-->  [bounded inbox, 8192]  --drain-->  Server.Step
 Link.Send  <--------------------------------------------------------   (all game callbacks)

 network goroutines                         game loop
 session reader  --Client.Deliver-->  [bounded inbox, 4096]  --drain-->  Client.Update
```

Server:

| Method or callback | Where it may run |
|---|---|
| `NewServer`, `RegisterWorld`, `RegisterEntityType`, `RegisterInteraction`, `RegisterTransaction` | Setup, before the first `Step` or `Run`; the `Register*` methods return an error afterwards |
| `Step`, `Run` | Exactly one goroutine at a time. `Run` steps in real time with bounded catch-up; `Step` advances one tick |
| `World`, `PlayerState` | The simulation goroutine (inside `OnTick` or `Do`), or while the server is not running |
| `Deliver`, `Attach`, `AttachContext`, `Detach`, `DetachContext`, `Do`, `Stop`, `Stats`, `Tick` | Any goroutine |
| `Listen` | Any goroutine; starts one goroutine that pumps session events and inbound messages, and one that runs the simulation. A server can be listened on once; `Listener.Close` stops it |
| `Simulation.Step`, `NewPlayer`, `Position`, `AllowJoin`, `AllowRegionSubscribe`, `Permission`, interaction handlers, `OnTick`, `OnEffect`, `Interest.Relevancy`, `EntityType.Position`, `InputPolicy.Predict` | Always on the simulation goroutine. They must not block for long, because they stall the tick |
| `TickContext` | Valid only inside the `OnTick` or `Do` callback that received it |

`Deliver` never blocks. When the inbox is full it drops the message, counts it in
`ServerStats.InboxDropped`, and returns `ErrDropped`, whatever the channel. The
networked runtime (`Listen`) disconnects a session whose reliable message was
dropped, because reliable data must never be lost silently. The
inbox holds control events (`Attach`, `Detach`) with a blocking send that gives
up when the server is stopped (`ErrStopped`) or the context passed to
`AttachContext` or `DetachContext` is done.

Client:

* Every method is safe for concurrent use; one internal mutex serialises them.
  `Update` and `Presentation` normally run on the game loop, `Deliver` on
  network goroutines.
* The callbacks (`OnEffect`, `OnCorrection`, `OnEventStatus`, `OnResult`) run
  synchronously with the client's lock held, inside `Update` or `SubmitEvent`.
  Do not call back into the `Client` from them; copy the data and return.
* `Replica()` returns a replica that is not safe for concurrent use. Use it only
  on the goroutine that calls `Update`.
* `Dial` starts two goroutines: one delivers inbound messages and one handles
  session events. `Connection.Close` stops them.

Both `Server` and `Client` accept any transport that implements `netcode.Link`
(`Send(protocol.Message, protocol.Channel) error`). `Link` implementations must
be safe for concurrent use and must not block: return an error when the queue
is full. The session adapter used by `Listen` and `Dial` sends reliable
messages, and unreliable messages while UDP is not yet bound, through the
non-blocking reliable queue.

## Runtime world registration

Register setup worlds with `Server.RegisterWorld` before starting the simulation.
While the simulation runs, submit a `Server.Do` callback and call
`TickContext.RegisterWorlds(worlds...)` inside it. `Do` queues the operation
from any goroutine. `RegisterWorlds` validates the whole batch before adding
the worlds and their live views. Duplicate IDs and duplicate nonempty names
return an error.

`Client.JoinWorldName(name)` sends a reliable named join and returns its request
ID. Known names use the registered world. For an unknown name the server calls
`ServerConfig.ResolveWorld(ctx, name)` on the simulation goroutine. The callback
can load a persisted world or build one, optionally using
`ctx.RegisterWorlds` to publish a group of related worlds together. The server
registers the returned world if the callback has yet to register it. Resolver
errors are sent to the requesting client as join rejections.

`ClientConfig.OnWorldJoinAccept` and `OnWorldJoinReject` receive the response
during `Client.Update`. Read the echoed request ID to correlate the response and
read `Metadata` from an acceptance to initialize the scene. Resume acceptances
have request ID zero. Defer calls into the client until after `Update` returns.

## Deterministic testing with nettest

`nettest.Harness` wires one `Server` and several `Client`s through
`netsim` links on a `clock.Manual`. Every message is encoded with the real wire
format, so the test exercises header handling, acknowledgments, size limits and
decoding too.

* `nettest.New(nettest.Config{Seed, TickRate, FrameRate, Resolution}, clk, srv)`
  with defaults 60 Hz server, 120 Hz client frames, 1 ms virtual time step.
* `AddClient(id, client, nettest.Path)` connects a client; `Symmetric(c)`
  applies the same `netsim.Conditions` (latency, jitter, loss, burst loss,
  duplication, reordering, bandwidth, outages) in both directions.
* `Run(d)` advances virtual time; `RunUntil(max, cond)` advances until
  `cond` holds. `SetPath` changes conditions mid-test; `Disconnect` and
  `Reconnect` simulate a transport loss and resume.
* `OnFrame` observes the presentation after every client frame.

Because the clock is virtual and the impairments are seeded, a failing run
reproduces exactly. The repository's own tests
([`integration_test.go`](integration_test.go)) use the harness to check that
prediction converges under loss, input redundancy recovers dropped packets,
events execute exactly once, and interactions are atomic and idempotent.

## Configuration

Zero values select the defaults below. `go doc` lists every field.

### Server (`ServerConfig`)

| Field | Default | Meaning |
|---|---|---|
| `TickRate` | 60 Hz | Simulation rate. The client must use the same rate |
| `SnapshotRate` | 20 Hz | Snapshot rate; never above `TickRate`. Derived exactly from tick numbers (`tick.Divider`) |
| `Simulation`, `StateCodec`, `InputCodec` | required | The game contract |
| `PlayerType` | id 1, `"player"`, `ModePredictedOwner`, `ByteDelta` | Player entity type. A custom value must also be set on the client |
| `NewPlayer` | zero state | Initial state of a joining player |
| `Position` | origin | Player position for interest management |
| `Input` | see below | Input buffering and fallbacks |
| `Interest` | disabled | Area-of-interest configuration |
| `DependencyRadius` | `Interest.RegionRadius` | Radius of regions whose revisions a snapshot reports as dependencies for world-aware replay |
| `MaxPlayers` | 1024 | Known players; extra attachments get an error message |
| `InboxSize` | 8192 | Inbound message queue |
| `MaxPendingRequests` | 64 | Queued interactions per player; excess are answered with an error result |
| `BaselineHistory` | 32 | Sent snapshots retained per player as delta baselines |
| `ReconnectGrace` | 30 s | How long a disconnected player is kept for resume |
| `MaxCatchUpSteps` | 5 | Ticks per scheduler wake-up in `Run`; excess time is dropped and counted as overrun |
| `Store` | in-memory | Interaction and inventory storage |
| `PersistRegions` | false | Write patched regions to the store inside interaction transactions |
| `Permission` | none | Global interaction permission callback |
| `AllowRegionSubscribe` | nil: deny | Decides explicit region subscription requests |
| `MaxExplicitRegions` | 16 | Explicitly subscribed regions per player |
| `AllowJoin` | allow all | Decides whether a player may join a world |
| `OnTick`, `OnEffect` | none | Per-tick hook and authoritative effect sink |
| `Limits` | protocol defaults (1200-byte datagrams) | Frame size limits |
| `Clock`, `Logger` | real time, `slog.Default()` | Injectable for tests |

`InputPolicy`:

| Field | Default | Meaning |
|---|---|---|
| `Missing` | `sim.MissingRepeatLast` | Fallback for a tick without input |
| `MissingTimeout` | 15 ticks | Ticks `MissingRepeatLast` repeats the last input before using neutral |
| `DisconnectTimeout` | 120 ticks | Missing ticks after which neutral input is used under every policy |
| `MaxFutureTicks` | 32 | How far ahead of the last simulated tick inputs are accepted; also sizes the buffer |
| `Neutral`, `Predict` | zero input, none | Neutral input and the `MissingCustom` callback |
| `LateEvents` | `input.LateExecute` | Events that arrive after their tick: execute at the next tick, or reject |
| `EventExpire` | 30 ticks | Default event validity window |

### Client (`ClientConfig`)

| Field | Default | Meaning |
|---|---|---|
| `TickRate` | 60 Hz | Must equal the server's; a mismatch is logged as a warning |
| `InputRate` | 30 Hz | Input packet rate |
| `SnapshotRate` | 20 Hz | Expected snapshot rate (sizes the interpolation delay) |
| `Simulation`, `StateCodec`, `InputCodec` | required | The same game contract as the server |
| `StateOps` | required | `Equal` or `Error` must be set; `NewClient` returns an error otherwise. `sim.ComparableOps[S]()` covers comparable state types |
| `Tolerance` | 0 | Largest `StateOps` error treated as a match; use a small positive value for floating-point state |
| `Position` | none | Visual position of a state; without it smoothing is disabled and `LocalPresentation.Position` stays zero |
| `Interpolate` | discrete steps | Blend two remote player states |
| `Extrapolate`, `Underrun`, `MaxExtrapolation` | none, `interp.Freeze`, 250 ms | Underrun behaviour for remote players |
| `RemoteTypes` | none | Decoders and interpolators of non-player entity types |
| `Smoothing` | linear, 100 ms | Correction smoothing (`smoothing.Config`) |
| `RegionFactory`, `Partition` | none | Decode world regions; without a factory, world replication is off |
| `HistoryCapacity` | 256 ticks | Predicted history |
| `MaxRollbackTicks` | `HistoryCapacity` | Longest replay; beyond it the client hard-resyncs |
| `MaxDeferrals`, `MaxDeferTicks` | 12, 60 | How long a reconciliation waits for world history before a hard resync |
| `DependencyTimeout` | 500 ms | How long unsatisfied region dependencies are awaited before a region resync request |
| `EventExpire` | 30 ticks | Event validity window |
| `Redundancy` | 8 commands per packet, history 256, max age 60 ticks | `input.SenderConfig` |
| `TimeSync`, `Prediction`, `Interpolation` | see below | `timesync` configuration |
| `InboxSize` | 4096 | Inbound message queue |
| `OnEffect`, `OnCorrection`, `OnEventStatus`, `OnResult` | none | Callbacks, see the threading model |

Timing defaults (`timesync`):

| Area | Defaults |
|---|---|
| Clock estimator | 32-sample window, 3 s maximum RTT, 5 requests 100 ms apart, then every 1 s, drift bounded to 1% |
| Prediction lead | target `ceil((one-way + 2 x RTT variation + input interval + 1 tick) / tick)` plus server-feedback adjustment; clamped to 1..60 ticks; moves 4 ticks per second; time scale within 5%, catch-up at 2x when more than 12 ticks behind, hold when more than 12 ahead; at most 8 ticks per frame |
| Server feedback | target slack 2 ticks, dead band 1.5 ticks; adds up to 8 ticks of lead, never removes lead below the latency-based target |
| Interpolation delay | one snapshot interval plus loss cover (up to 3 lost snapshots, 1% underrun target) plus mean snapshot age plus 2 x jitter plus 20 ms; clamped to 50 ms..1 s; rises immediately, falls at most 2 ticks per second; playback rate within 10%; snaps at 500 ms error |

## Overriding policies

### Missing input

```go
Input: netcode.InputPolicy[game.Input]{
	Missing:           sim.MissingCustom,
	MissingTimeout:    15,
	DisconnectTimeout: 120,
	Neutral:           game.Input{},
	Predict:           func(last game.Input, missed int) game.Input { return last },
	LateEvents:        input.LateReject,
},
```

`MissingRepeatLast` repeats the last real input for `MissingTimeout` ticks, then
uses `Neutral`. `MissingNeutral` always uses `Neutral`. `MissingCustom` calls
`Predict`. A disconnected player always receives `Neutral`. Events are never
repeated by a fallback. The simulation sees `ctx.Missing == true` for a
synthesised input.

### Underrun and extrapolation

When the render tick passes the newest snapshot of a remote entity, the default
holds the last value. To extrapolate, set the policy and a function; the
extrapolation distance is capped.

```go
Underrun:         interp.Extrapolate,
MaxExtrapolation: 150 * time.Millisecond,
Extrapolate: func(h []interp.Snapshot[game.State], ahead, dt float64) game.State {
	last := h[len(h)-1].Value
	if len(h) < 2 {
		return last
	}
	prev := h[len(h)-2]
	perTick := (last.X - prev.Value.X) / float64(h[len(h)-1].Tick-prev.Tick)
	last.X += perTick * ahead
	return last
},
```

`ahead` is in ticks and `dt` is the tick length in seconds. After an underrun
ends, presentation blends back to interpolation. The `interp` package also
provides ready-made interpolators (`Lerp`, `LerpVec3`, `LerpAngle`,
`SlerpQuat`, Hermite) and extrapolators (`ExtrapolateVec3`,
`VelocityExtrapolator`).

### Smoothing

```go
Smoothing: smoothing.Config{
	Mode:          smoothing.Exponential,
	HalfLife:      60 * time.Millisecond,
	Tolerance:     0.01,
	SnapThreshold: 4,
},
```

A correction smaller than `Tolerance` is applied instantly, one at least
`SnapThreshold` snaps, and anything between is hidden by a decaying
presentation offset (`Linear` over `Duration`, or `Exponential` with a
`HalfLife`). The simulation state is never modified;
`LocalPresentation.Position` is the simulated position plus the offset and
`LocalPresentation.Offset` is the offset itself.

### Interest

```go
Interest: interest.Config{
	Mode:         interest.ModeRegion,
	RegionRadius: 32,
	Hysteresis:   8,
	MaxEntities:  200,
	MaxRegions:   25,
	Relevancy: func(o interest.Observer, e interest.Entity) interest.Relevance {
		if inSameParty(o.Player, e.Owner) {
			return interest.RelevanceAlways
		}
		return interest.RelevanceDefault
	},
},
```

`ModeDisabled` (the default) makes every entity in the player's world
relevant. `ModeRadius` uses `Radius` around the player, `ModeRegion` uses the
entities inside the regions around the player. `Hysteresis` is extra distance
before something leaves interest. `RelevanceAlways` and `RelevanceNever`
override the mode; the player's own entity is always visible. The callback sees
the entity id, world, position and owner only. Region streaming follows
`RegionRadius` around the player; `world.Config.ReplicateWhole` sends every
region of a small world to every member.

Clients may request additional regions with an explicit subscription. The
server denies these unless `AllowRegionSubscribe` is set, and caps them at
`MaxExplicitRegions` per player.

### Synchronisation modes and delta codecs

Choose a `replication.SyncMode` for each entity type:

| Mode | Transport | Sent to | Client presentation |
|---|---|---|---|
| `ModePredictedOwner` | Unreliable snapshots, delta | In-interest players | Owner predicts and reconciles; others interpolate |
| `ModeInterpolated` | Unreliable snapshots, delta | In-interest players | Interpolated |
| `ModeLatestOnly` | Unreliable snapshots | In-interest players | Newest state only |
| `ModeOnChange` | Unreliable snapshots, omitted while equal to the acknowledged baseline | In-interest players | Newest state only |
| `ModeReliable` | Reliable entity snapshot when the state changes | In-interest players | Newest state only |
| `ModeOwnerOnly` | Unreliable snapshots | The owner only | Newest state only |

`replication.Type.Delta` selects the delta codec; `nil` disables delta
compression for the type. `replication.ByteDelta{}` is a generic run-length codec
for fixed-layout encodings. Implement `replication.DeltaCodec` (`Diff` and
`Apply`) for a game-aware codec, and give the same `Type` to the client.

Server-driven entities are changed from `OnTick` or `Server.Do` through the
`TickContext`: `SpawnEntity`, `DespawnEntity`, `SetEntityState(id, state, teleport)`,
and `ApplyPatch(world, region, data)` for world regions.

### Storage

Interactions run inside transactions on a `store.Store`:

```go
fs, err := store.OpenFile("world.wal")
if err != nil {
	log.Fatal(err)
}
defer fs.Close()

cfg.Store = fs
cfg.PersistRegions = true
```

`store.NewMemory()` is the default and is lost on exit. `store.OpenFile` is a
write-ahead log with one checksummed, fsynced record per committed
transaction; call `Compact` to bound the log. To use a database, implement
`store.Store` (`View`, `Update`, `Durability`, `Close`) with atomic `Update`
transactions and report `store.DurabilityAtomicFsync` only if a committed
transaction survives a crash. The guarantees are described in
[DESIGN.md](DESIGN.md#13-interactions-idempotency-atomicity-and-durability).

### Authorization hooks

| Hook | Purpose |
|---|---|
| `ServerConfig.AllowJoin` | Accept or reject a join request for a world |
| `ServerConfig.Permission`, per-kind permission on `RegisterInteraction` | Accept or reject an interaction before the handler runs |
| `ServerConfig.AllowRegionSubscribe` | Accept explicit region subscriptions; denied when nil |
| `session.ServerConfig.Authenticate` | Validate a new session at the protocol level |

Interaction requests are only accepted for the world the player is currently
in, and a request `kind` is limited to 64 bytes. Unknown kinds and permission
denials are rejected without leaving an idempotency record; handler rejections
are recorded and replayed to duplicates.

## Observability

* `Server.Stats()` returns `ServerStats`: tick, players, entities, input
  counters (received, duplicate, late, future, missing), event counters,
  snapshot and delta counters, region traffic, interaction counters, inbox
  drops, scheduler overruns, and the longest step.
* `Client.Stats()` returns `ClientStats`: synchronised flag, RTT, jitter,
  estimated server tick, prediction lead, interpolation delay and playback rate,
  input and event queues, snapshot counters, missing baselines, prediction
  counters (reconciliations, corrections, replayed ticks, error), smoothing,
  interpolation (underruns, extrapolation time), world replica counters, and
  transport statistics when the link reports them.
* `OnCorrection` receives every reconciliation that changed the local state.
* `OnEventStatus` and `OnResult` report event and interaction outcomes.
* Both sides log through `log/slog`.

## Package index

| Package | Role |
|---|---|
| `netcode` (root) | `Server[S, I]`, `Client[S, I]`, configs, `Listen` and `Dial` over `sandbox-protocol/session`, `Link`, `Wire`, `TickContext`, stats |
| `sim` | Contracts: `Tick`, ids, `Simulation`, `Context`, `Event`, `Effect`, `Codec`, `CodecFuncs`, `StateOps`, `MissingInputPolicy`, `WorldTimeline` |
| `tick` | Drift-free fixed-timestep `Scheduler`, `Every`, `Divider`, `Rate`, real-time `Runner` |
| `timesync` | `Estimator`, `PredictionClock`, `InterpolationClock` |
| `input` | Client `Sender` and `EventSender`; server `Buffer` and `EventBuffer` |
| `prediction` | `Predictor` with rollback, replay, deferral and hard resync |
| `interp` | Snapshot `Buffer`, `EntityBuffers`, interpolators and extrapolators |
| `smoothing` | `Corrector` and value spaces (scalar, vectors, angle) |
| `replication` | Entity `Registry`, `Type`, `SyncMode`, `Set`, `DeltaCodec`, `ByteDelta`, `Baselines`, `Receiver` |
| `world` | `World`, `Region`, `Patch`, `Partitioner`, `View`, client `Replica` |
| `interest` | `Manager`, `Config`, `Grid` partitioner |
| `interaction` | `Processor`, `Handler`, `Context`, `Permission`, results |
| `store` | `Store`, `Memory`, `File`, typed records (`Inventory`, `TransactionRecord`), `Repository` |
| `nettest` | Deterministic `Harness` over `netsim` and a manual clock |
| `mathx` | `Vec2`, `Vec3`, `Quat`, angle and Hermite helpers |
| `stats` | `EWMA`, `Window` |
| `examples/platformer` | Reference game code (a library used by the examples and tests) |

Each package has a package comment and documented exported identifiers;
`go doc github.com/williamsebastianliman/sandbox-networking/netcode/<package>` shows them.

## Examples

Run both from this directory. They use the deterministic harness and print a
report; they exit with status 1 if the clients diverge from the server.

```
go run ./examples/movement
go run ./examples/sandbox
```

* [`examples/movement`](examples/movement/main.go): three players on impaired
  networks (loss, jitter, duplication); prediction, reconciliation,
  interpolation, smoothing, exactly-once jump events. Flags: `-duration`, `-seed`.
* [`examples/sandbox`](examples/sandbox/main.go): a world streamed region by
  region, an NPC and a sign as entities, mining and building with inventories,
  a duplicate request that does not pay twice, and reconciliation against a
  wall built in front of a predicting player.
* [`examples/platformer`](examples/platformer/platformer.go): the game code both
  use: state, input, codecs, a simulation that collides with tile regions, and
  interaction handlers.

Protocol-level usage without netcode is shown by Example A in
[`../protocol`](../protocol/README.md#example).

## Security

The plain TCP and UDP transport is a development transport. It has no
confidentiality; do not expose it to the public internet in production without
TLS for the reliable channel and DTLS (or an equivalent secure channel) for
datagrams. The optional `AUTH_TAG` on datagrams gives integrity and origin
authentication, not confidentiality.

Within the framework:

* All game payloads (`Decode` of state and input, region patches, interaction
  data) come from untrusted peers. Validate them.
* Explicit region subscription is denied unless `AllowRegionSubscribe` allows it.
* The server drops inbound messages when its inbox is full instead of growing
  without bound; reliable requests are not retried by the framework.
* `PlayerID` is the protocol session id. It is stable across a resume and
  changes with every new connection, so persistent accounts must be mapped by
  the game, not by `PlayerID`.

See [sandbox-protocol SPEC.md](../protocol/SPEC.md#19-security-considerations)
for the protocol-level analysis.

## Further reading

* [DESIGN.md](DESIGN.md): architecture, algorithms, guarantees, and known
  limitations.
* [../PROGRESS.md](../PROGRESS.md): project status and architecture contract.
* [../sandbox-protocol/SPEC.md](../protocol/SPEC.md): the wire format.

## Testing

```
go test ./...
go test -race ./...
go vet ./...
```

`go test -short ./...` skips the real-socket end-to-end test.
